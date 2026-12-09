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
	"strings"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/gomodule/redigo/redis"
)

const (
	keyTypeNone   = "none"
	keyTypeStream = "stream"

	// DefaultBatchSize and DefaultBatchDelay are the default sdk.batch.size and
	// sdk.batch.delay of the destination.
	DefaultBatchSize  = 10000
	DefaultBatchDelay = 100 * time.Millisecond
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
	// AcceptUnsyncedWrites acknowledges stream entries without waiting for
	// the server to sync them to its append-only file (mode stream). Off by
	// default: Redis acknowledges XADD from memory, so a Redis crash loses
	// entries the destination already acknowledged. With it off the
	// destination issues WAITAOF 1 0 after each batch and refuses to open
	// (REDIS_AOF_OFF) on a server where that cannot work: appendonly no, or
	// Redis before 7.2.
	AcceptUnsyncedWrites bool `json:"stream.acceptUnsyncedWrites" default:"false"`
	// SyncTimeout bounds the wait for the server to sync a batch to the
	// append-only file (mode stream). A batch that is not synced in time is
	// not acknowledged (REDIS_AOF_NOT_SYNCED).
	SyncTimeout time.Duration `json:"stream.syncTimeout" default:"5s"`
}

// Validate is called by the SDK after the configuration is decoded.
func (c *Config) Validate(ctx context.Context) error {
	errs := []error{c.DefaultDestinationMiddleware.Validate(ctx), c.Config.Validate()}
	// WAITAOF treats a timeout of 0 as "block forever", and a sub-millisecond
	// duration truncates to 0.
	if c.SyncTimeout < time.Millisecond {
		errs = append(errs, fmt.Errorf("%q must be at least 1ms, got %v", "stream.syncTimeout", c.SyncTimeout))
	}

	return errors.Join(errs...)
}

type Destination struct {
	sdk.UnimplementedDestination

	config Config
	client redis.Conn
}

// NewDestination returns an instance of sdk.Destination
func NewDestination() sdk.Destination {
	d := &Destination{}
	// Defaults of the destination's batching (conn-sdk-cli specgen writes a
	// non-zero initial value into connector.yaml as the parameter's default).
	// Chosen from the measurements in benchmarks/redis-destination (README,
	// "Durability and throughput"). The SDK's own default is no batching, which
	// makes the destination issue one WAITAOF per record: under appendfsync
	// everysec that measured 1.0 record/s, against 9842 records/s at 10000.
	d.config.BatchSize = DefaultBatchSize
	d.config.BatchDelay = DefaultBatchDelay

	return sdk.DestinationWithMiddleware(d)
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

	if err := d.validateKey(redisClient); err != nil {
		return err
	}

	if d.config.Mode == config.ModeStream {
		if err := d.checkNotReplica(); err != nil {
			return err
		}

		return d.checkAOF(ctx)
	}

	return nil
}

// checkNotReplica refuses a replica: it rejects writes, and the entries a
// replica later promoted would accept are not the primary's.
func (d *Destination) checkNotReplica() error {
	info, err := redis.String(d.client.Do("INFO", "replication"))
	if err != nil {
		return fmt.Errorf("INFO replication: %w", err)
	}

	for _, line := range strings.Split(info, "\n") {
		if role, ok := strings.CutPrefix(strings.TrimSpace(line), "role:"); ok && role == "slave" {
			return &codes.Error{
				Code:  codes.DestinationReplica,
				Param: "redis.host",
				Msg:   fmt.Sprintf("%s:%s is a replica (role:slave); a replica rejects writes", d.config.Host, d.config.Port),
				Fix:   "point redis.host and redis.port at the primary",
			}
		}
	}

	return nil
}

// checkAOF fails Open on a server that cannot confirm writes reached disk.
// Invariant 1: an entry is acknowledged only after it is durably handled,
// and Redis acknowledges XADD from memory.
// guard: stream-aof-open tests=TestDestinationAOF_
func (d *Destination) checkAOF(ctx context.Context) error {
	if d.config.AcceptUnsyncedWrites {
		sdk.Logger(ctx).Warn().Str("code", codes.AOFOff).
			Msg("stream.acceptUnsyncedWrites is set: entries are acknowledged from memory; a Redis crash loses entries already acknowledged")

		return nil
	}

	return d.waitAOF()
}

// waitAOF blocks until everything this connection wrote is synced to the
// append-only file (WAITAOF 1 0, Redis 7.2+).
func (d *Destination) waitAOF() error {
	ms := d.config.SyncTimeout.Milliseconds()

	reply, err := redis.Values(d.client.Do("WAITAOF", 1, 0, ms))
	if err != nil {
		return &codes.Error{
			Code:  codes.AOFOff,
			Param: "stream.acceptUnsyncedWrites",
			Msg: fmt.Sprintf("stream %q: the server cannot confirm writes reached disk (WAITAOF failed: %v); "+
				"Redis acknowledges XADD from memory, so a crash would lose entries already acknowledged", d.config.RedisKey, err),
			Fix: "run Redis 7.2 or later with appendonly yes (appendfsync always for the strongest guarantee), " +
				"or set stream.acceptUnsyncedWrites: true to acknowledge from memory",
			Err: err,
		}
	}

	if len(reply) < 1 {
		return fmt.Errorf("unexpected WAITAOF reply: %v", reply)
	}

	if local, _ := redis.Int(reply[0], nil); local < 1 {
		return &codes.Error{
			Code:  codes.AOFNotSynced,
			Param: "stream.syncTimeout",
			Msg: fmt.Sprintf("stream %q: the batch was not synced to the append-only file within %v", d.config.RedisKey,
				d.config.SyncTimeout),
			Fix: "the batch is not acknowledged and is redelivered; check disk latency and appendfsync, or raise stream.syncTimeout",
		}
	}

	return nil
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
		n, err := d.writeStream(rec)

		// Invariant 1: whatever the call acknowledges (the n records before
		// a failure included) is acknowledged only after the server synced it
		// to disk. Entries XADDed above are in memory until now. If the sync
		// cannot be confirmed, nothing is acknowledged: the whole batch is
		// redelivered.
		// guard: stream-aof-wait tests=TestDestinationAOF_
		if n > 0 && !d.config.AcceptUnsyncedWrites {
			if werr := d.waitAOF(); werr != nil {
				return 0, werr
			}
		}

		return n, err

	default:
		return 0, fmt.Errorf("invalid mode(%s) encountered", string(d.config.Mode))
	}
}

// writeStream XADDs the records in order and returns how many were written
// before the first failure.
func (d *Destination) writeStream(rec []opencdc.Record) (int, error) {
	key := d.config.RedisKey

	for i, r := range rec {
		if len(payloadBytes(r.Payload.After)) == 0 {
			return i, noPayload()
		}

		keyValArgs, err := payloadToStreamArgs(payloadBytes(r.Payload.After), d.config.WriteNestedAsJSON)
		if err != nil {
			return i, fmt.Errorf("invalid payload: %w", err)
		}

		args := append([]interface{}{key, "*"}, keyValArgs...)

		if _, err = d.client.Do("XADD", args...); err != nil {
			return i, fmt.Errorf("error streaming message to key(%s):%w", key, err)
		}
	}

	return len(rec), nil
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
