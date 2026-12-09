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

package destination

import (
	"context"
	"fmt"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/gomodule/redigo/redis"
	"github.com/rafaeljusto/redigomock"
	"github.com/stretchr/testify/assert"
)

func TestConfigure(t *testing.T) {
	tests := []struct {
		name    string
		cfg     map[string]string
		want    config.Config
		wantErr string
	}{{
		name:    "defaults: pubsub without opt-in",
		cfg:     map[string]string{config.KeyRedisKey: "key"},
		wantErr: "[REDIS_PUBSUB_LOSS_NOT_ACCEPTED]",
	}, {
		name: "pubsub with opt-in",
		cfg:  map[string]string{config.KeyRedisKey: "key", config.KeyPubSubAllowMessageLoss: "true"},
		want: config.Config{Host: "localhost", Port: "6379", RedisKey: "key", Mode: config.ModePubSub, PubSubAllowMessageLoss: true},
	}, {
		name: "stream",
		cfg: map[string]string{
			config.KeyHost: "redis.local", config.KeyPort: "6380", config.KeyRedisKey: "key",
			config.KeyDatabase: "1", config.KeyPassword: "p", config.KeyMode: "stream",
		},
		want: config.Config{Host: "redis.local", Port: "6380", RedisKey: "key", Database: 1, Password: "p", Mode: config.ModeStream},
	}, {
		name:    "invalid mode",
		cfg:     map[string]string{config.KeyRedisKey: "key", config.KeyMode: "test"},
		wantErr: `"mode"`,
	}, {
		name:    "negative database",
		cfg:     map[string]string{config.KeyRedisKey: "key", config.KeyMode: "stream", config.KeyDatabase: "-1"},
		wantErr: `"redis.database" must not be negative`,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := &Destination{}
			err := test.ConfigureDestination(context.Background(), d, tt.cfg)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, d.config.Config)
		})
	}
}

func TestNewDestination(t *testing.T) {
	svc := NewDestination()
	assert.NotNil(t, svc)
}

func TestOpenErr(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)

	d := new(Destination)
	d.config.Host = mr.Host()
	d.config.Port = mr.Port()
	d.config.Mode = "invalid_mode"
	d.config.Password = "dummy_password"
	mr.RequireAuth(d.config.Password)
	assert.EqualError(t, d.Open(context.Background()), "invalid mode(invalid_mode) encountered")
}

func TestOpenWithUserAuth(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)

	d := new(Destination)
	d.config.Host = mr.Host()
	d.config.Port = mr.Port()
	// miniredis has no INFO replication and no WAITAOF: the stream Open path (replica check, AOF check) is
	// tested against real Redis in TestDestinationAOF_*.
	d.config.Mode = config.ModePubSub
	d.config.Username = "dummy_user"
	d.config.Password = "dummy_password"
	mr.RequireUserAuth(d.config.Username, d.config.Password)
	assert.NoError(t, d.Open(context.Background()))
}

func TestOpen(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	d := new(Destination)
	d.config.Host = mr.Host()
	d.config.Port = mr.Port()
	// miniredis has no INFO replication and no WAITAOF: the stream Open path (replica check, AOF check) is
	// tested against real Redis in TestDestinationAOF_*.
	d.config.Mode = config.ModePubSub
	assert.NoError(t, d.Open(context.Background()))
}

func TestValidateKey(t *testing.T) {
	tests := []struct {
		name string
		mode config.Mode
		fn   func(conn *redigomock.Conn)
		err  error
	}{
		{
			name: "validate pubsub",
			mode: config.ModePubSub,
			fn:   func(*redigomock.Conn) {},
			err:  nil,
		}, {
			name: "validate stream, type none",
			mode: config.ModeStream,
			fn: func(conn *redigomock.Conn) {
				conn.Command("TYPE", "dummy_key").Expect("none")
			},
			err: nil,
		}, {
			name: "validate stream, type stream",
			mode: config.ModeStream,
			fn: func(conn *redigomock.Conn) {
				conn.Command("TYPE", "dummy_key").Expect("stream")
			},
			err: nil,
		}, {
			name: "validate stream fails",
			mode: config.ModeStream,
			fn: func(conn *redigomock.Conn) {
				conn.Command("TYPE", "dummy_key").Expect("string")
			},
			err: fmt.Errorf(`[REDIS_KEY_WRONG_TYPE] key "dummy_key" is of type string, expected a stream or no key (parameter "redis.key"). Fix: point redis.key at a stream or an unused key name`),
		}, {
			name: "invalid mode",
			mode: config.Mode("dummy_mode"),
			fn:   func(*redigomock.Conn) {},
			err:  fmt.Errorf("invalid mode(dummy_mode) encountered"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := redigomock.NewConn()
			tt.fn(c)
			d := new(Destination)
			d.config.Mode = tt.mode
			d.config.RedisKey = "dummy_key"
			err := d.validateKey(c)
			if tt.err != nil {
				assert.EqualError(t, err, tt.err.Error())
			} else {
				assert.Nil(t, err)
			}
		})
	}
}

func TestWrite(t *testing.T) {
	validJSON := []byte(`{"some":"json"}`)
	invalidJSON := []byte(`1,2,3,4`)
	key := "dummy_key"

	tests := []struct {
		name        string
		data        opencdc.Record
		fn          func(conn *redigomock.Conn)
		err         error
		destination Destination
	}{
		{
			name: "invalid channel",
			data: opencdc.Record{
				Payload: opencdc.Change{After: opencdc.RawData(validJSON)},
			},
			fn: func(conn *redigomock.Conn) {
				conn.GenericCommand("PUBLISH").ExpectError(fmt.Errorf("invalid channel"))
			},
			err: fmt.Errorf("error publishing message to channel(dummy_key): invalid channel"),
			destination: Destination{
				config: Config{Config: config.Config{
					Mode:     config.ModePubSub,
					RedisKey: key,
				}},
			},
		}, {
			name: "pubsub success",
			data: opencdc.Record{
				Payload: opencdc.Change{After: opencdc.RawData(validJSON)},
			},
			fn: func(conn *redigomock.Conn) {
				conn.GenericCommand("PUBLISH").Expect(1).ExpectError(nil)
			},
			err: nil,
			destination: Destination{
				config: Config{Config: config.Config{
					Mode:     config.ModePubSub,
					RedisKey: key,
				}},
			},
		},
		{
			name: "stream success",
			data: opencdc.Record{
				Payload: opencdc.Change{After: opencdc.RawData(validJSON)},
			},
			err: nil,
			fn: func(conn *redigomock.Conn) {
				conn.Command("XADD", key, "*", "some", "json").Expect("dummy_id")
				conn.Command("WAITAOF", 1, 0, int64(5000)).Expect([]interface{}{int64(1), int64(0)})
			},
			destination: Destination{
				config: Config{SyncTimeout: 5 * time.Second, Config: config.Config{
					Mode:     config.ModeStream,
					RedisKey: key,
				}},
			},
		}, {
			name: "stream failed",
			data: opencdc.Record{
				Payload: opencdc.Change{After: opencdc.RawData(validJSON)},
			},
			err: fmt.Errorf("error streaming message to key(dummy_key):dummy_error"),
			fn: func(conn *redigomock.Conn) {
				conn.Command("XADD", key, "*", "some", "json").ExpectError(fmt.Errorf("dummy_error"))
			},
			destination: Destination{
				config: Config{Config: config.Config{
					Mode:     config.ModeStream,
					RedisKey: key,
				}},
			},
		},
		{
			name: "invalid mode",
			data: opencdc.Record{
				Payload: opencdc.Change{After: opencdc.RawData(invalidJSON)},
			},
			err: fmt.Errorf("invalid mode(test) encountered"),
			destination: Destination{
				config: Config{Config: config.Config{
					Mode: "test",
				}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := redigomock.NewConn()
			defer conn.Close()
			if tt.fn != nil {
				tt.fn(conn)
			}
			tt.destination.client = conn
			n, err := tt.destination.Write(context.Background(), []opencdc.Record{tt.data})
			if tt.err != nil {
				assert.NotNil(t, err)
				assert.EqualError(t, err, tt.err.Error())
			} else {
				assert.Equal(t, n, 1)
				assert.Nil(t, err)
			}
		})
	}
}

func TestTeardown(t *testing.T) {
	tests := []struct {
		name   string
		client redis.Conn
		err    error
	}{
		{name: "client is nil", client: nil, err: nil},
		{name: "close succeeds", client: redigomock.NewConn(), err: nil},
		{name: "close fails", client: func() *redigomock.Conn {
			conn := redigomock.NewConn()
			conn.CloseMock = func() error {
				return fmt.Errorf("close failed")
			}
			return conn
		}(), err: fmt.Errorf("close failed")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := Destination{client: tt.client}
			err := d.Teardown(context.Background())
			if tt.err == nil {
				assert.NoError(t, err)
				return
			}
			assert.EqualError(t, err, tt.err.Error())
		})
	}
}
