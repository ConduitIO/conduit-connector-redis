// Copyright © 2022 Meroxa, Inc. & Gophers Lab Technologies Pvt. Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/source/mocks"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func TestConfigure(t *testing.T) {
	tests := []struct {
		name    string
		cfg     map[string]string
		want    Config
		wantErr string
	}{{
		name:    "defaults: pubsub without opt-in",
		cfg:     map[string]string{config.KeyRedisKey: "key"},
		wantErr: "[REDIS_PUBSUB_LOSS_NOT_ACCEPTED]",
	}, {
		name: "pubsub with opt-in",
		cfg:  map[string]string{config.KeyRedisKey: "key", config.KeyPubSubAllowMessageLoss: "true"},
		want: Config{Config: config.Config{
			Host: "localhost", Port: "6379", RedisKey: "key", Mode: config.ModePubSub, PubSubAllowMessageLoss: true,
		}, PollingPeriod: time.Second},
	}, {
		name: "all keys",
		cfg: map[string]string{
			config.KeyHost: "redis.local", config.KeyPort: "6380", config.KeyRedisKey: "key",
			config.KeyDatabase: "2", config.KeyUsername: "u", config.KeyPassword: "p",
			config.KeyMode: "stream", config.KeyPollingPeriod: "250ms",
		},
		want: Config{Config: config.Config{
			Host: "redis.local", Port: "6380", RedisKey: "key", Database: 2,
			Username: "u", Password: "p", Mode: config.ModeStream,
		}, PollingPeriod: 250 * time.Millisecond},
	}, {
		name:    "missing key",
		cfg:     map[string]string{config.KeyMode: "stream"},
		wantErr: `"redis.key"`,
	}, {
		name:    "invalid database",
		cfg:     map[string]string{config.KeyRedisKey: "key", config.KeyMode: "stream", config.KeyDatabase: "database"},
		wantErr: `"redis.database"`,
	}, {
		name:    "invalid mode",
		cfg:     map[string]string{config.KeyRedisKey: "key", config.KeyMode: "list"},
		wantErr: `"mode"`,
	}, {
		name:    "zero polling period",
		cfg:     map[string]string{config.KeyRedisKey: "key", config.KeyMode: "stream", config.KeyPollingPeriod: "0s"},
		wantErr: `"pollingPeriod" must be positive`,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &Source{}
			err := test.ConfigureSource(context.Background(), s, tt.cfg)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			assert.NoError(t, err)
			tt.want.DefaultSourceMiddleware = s.config.DefaultSourceMiddleware
			assert.Equal(t, tt.want, s.config)
		})
	}
}

func TestNewSource(t *testing.T) {
	svc := NewSource()
	assert.NotNil(t, svc)
}

func TestOpen(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		source Source
	}{
		{
			name: "open stream",
			err:  nil,
			source: Source{
				config: Config{Config: config.Config{
					Mode: config.ModeStream,
				}, PollingPeriod: time.Second},
			},
		}, {
			name: "open errors",
			err:  errors.New("invalid mode(invalid_mode) encountered"),
			source: Source{
				config: Config{Config: config.Config{
					Mode: "invalid_mode",
				}, PollingPeriod: time.Second},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mr, err := miniredis.Run()
			assert.NoError(t, err)
			var s = tt.source
			s.config.Host = mr.Host()
			s.config.Port = mr.Port()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			err = s.Open(ctx, opencdc.Position{})
			if tt.err != nil {
				assert.EqualError(t, err, tt.err.Error())
			} else {
				assert.Nil(t, err)
			}
		})
	}
}

func TestOpenWithUserAuth(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := new(Source)
	s.config.Host = mr.Host()
	s.config.Port = mr.Port()
	s.config.Mode = config.ModeStream
	s.config.Username = "dummy_user"
	s.config.Password = "dummy_password"
	s.config.PollingPeriod = time.Millisecond
	mr.RequireUserAuth(s.config.Username, s.config.Password)
	assert.NoError(t, s.Open(ctx, opencdc.Position{}))
}

func TestRead(t *testing.T) {
	m := &mocks.Iterator{}
	m.On("Next", mock.Anything).Return(opencdc.Record{Position: opencdc.Position("1-0")}, nil).Once()
	m.On("Next", mock.Anything).Return(opencdc.Record{}, errors.New("mock error")).Once()
	s := Source{iterator: m}

	rec, err := s.Read(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, opencdc.Position("1-0"), rec.Position)

	_, err = s.Read(context.Background())
	assert.ErrorContains(t, err, "mock error")
}

func TestTeardown(t *testing.T) {
	tests := []struct {
		name   string
		source Source
		err    error
	}{
		{
			name: "no client",
			source: Source{
				iterator: nil,
			},
			err: nil,
		},

		{
			name: " with iterator",
			source: Source{
				iterator: func() Iterator {
					m := &mocks.Iterator{}
					m.On("Stop", mock.Anything).Return(errors.New("mock error"))
					return m
				}(),
			},
			err: fmt.Errorf("mock error"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.source.Teardown(context.Background())
			if tt.err != nil {
				assert.EqualError(t, err, tt.err.Error())
			} else {
				assert.Nil(t, err)
			}
		})
	}
}

func TestAck(t *testing.T) {
	var s Source
	test := struct {
		name string
		err  error
	}{
		name: "ack",
		err:  nil,
	}
	t.Run(test.name, func(t *testing.T) {
		err := s.Ack(context.Background(), opencdc.Position{})
		if test.err != nil {
			assert.NotNil(t, test.err, err)
		} else {
			assert.Nil(t, err)
		}
	})
}
