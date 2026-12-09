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
	"errors"
	"fmt"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/gomodule/redigo/redis"
)

const (
	keyTypeNone   = "none"
	keyTypeStream = "stream"
)

// Config is the destination configuration.
type Config struct {
	sdk.DefaultDestinationMiddleware
	config.Config

	// WriteNestedAsJSON writes a payload field whose value is an object, an
	// array or null as its compact JSON text (mode stream). Off by default:
	// the destination refuses such a record with REDIS_VALUE_UNSUPPORTED,
	// because the JSON text cannot be told apart from a string with the same
	// content.
	WriteNestedAsJSON bool `json:"stream.writeNestedAsJSON" default:"false"`
}

// Validate is called by the SDK after the configuration is decoded.
func (c *Config) Validate(ctx context.Context) error {
	return errors.Join(c.DefaultDestinationMiddleware.Validate(ctx), c.Config.Validate())
}

type Destination struct {
	sdk.UnimplementedDestination

	config Config
	client redis.Conn
}

// NewDestination returns an instance of sdk.Destination
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

// Config returns the destination configuration the SDK decodes into.
func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

// Open creates a connection to redis and validates the type to key using Type <key> command
func (d *Destination) Open(ctx context.Context) error {
	redisClient, err := d.config.Dial(ctx)
	if err != nil {
		return err
	}

	d.client = redisClient

	return d.validateKey(redisClient)
}

func (d *Destination) validateKey(client redis.Conn) error {
	switch d.config.Mode {
	case config.ModePubSub:
	// no need to verify the type or if the channel exists
	// as we can create channel with a key even if that key already exists and have some other data type

	case config.ModeStream:
		key := d.config.RedisKey
		keyType, err := redis.String(client.Do("TYPE", key))
		if err != nil {
			return fmt.Errorf("error fetching type of key(%s): %w", d.config.RedisKey, err)
		}
		if keyType != keyTypeNone && keyType != keyTypeStream {
			return &codes.Error{
				Code:  codes.KeyWrongType,
				Param: "redis.key",
				Msg:   fmt.Sprintf("key %q is of type %s, expected a stream or no key", key, keyType),
				Fix:   "point redis.key at a stream or an unused key name",
			}
		}
	default:
		return fmt.Errorf("invalid mode(%s) encountered", string(d.config.Mode))
	}
	return nil
}

// Write receives the record to be written and based on the mode either publishes to PUB/SUB channel
// or add as key-value pair to stream using XADD, the id of the newly added key is generated automatically
func (d *Destination) Write(ctx context.Context, rec []opencdc.Record) (int, error) {
	key := d.config.RedisKey

	switch d.config.Mode {
	case config.ModePubSub:
		for i, r := range rec {
			if r.Payload.After == nil {
				return i, noPayload()
			}
			_, err := d.doWithCtx(ctx, "PUBLISH", key, string(r.Payload.After.Bytes()))
			if err != nil {
				return i, fmt.Errorf("error publishing message to channel(%s): %w", key, err)
			}
		}

		return len(rec), nil

	case config.ModeStream:
		for i, r := range rec {
			if len(payloadBytes(r.Payload.After)) == 0 {
				return i, noPayload()
			}
			keyValArgs, err := payloadToStreamArgs(payloadBytes(r.Payload.After), d.config.WriteNestedAsJSON)
			if err != nil {
				return i, fmt.Errorf("invalid payload: %w", err)
			}

			args := []interface{}{
				key, "*",
			}

			args = append(args, keyValArgs...)

			_, err = d.client.Do("XADD", args...)
			if err != nil {
				return i, fmt.Errorf("error streaming message to key(%s):%w", key, err)
			}
		}

		return len(rec), nil

	default:
		return 0, fmt.Errorf("invalid mode(%s) encountered", string(d.config.Mode))
	}
}

// Teardown is called by conduit server to stop the destination connector
// the graceful shutdown is performed in this function
func (d *Destination) Teardown(_ context.Context) error {
	if d.client != nil {
		return d.client.Close()
	}
	return nil
}

func (d *Destination) doWithCtx(ctx context.Context, cmd string, args ...interface{}) (interface{}, error) {
	cwt, ok := d.client.(redis.ConnWithContext)
	if !ok {
		return d.client.Do(cmd, args)
	}
	return cwt.DoContext(ctx, cmd, args...)
}

// payloadBytes returns the payload's bytes, or nil when there is none.
func payloadBytes(d opencdc.Data) []byte {
	if d == nil {
		return nil
	}
	return d.Bytes()
}
