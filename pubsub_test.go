// Copyright © 2026 Meroxa, Inc. & Gophers Lab Technologies Pvt. Ltd.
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

package redis

import (
	"context"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/gomodule/redigo/redis"
)

// Pub/sub is fire and forget: a message published while nobody is
// subscribed is gone. The connector must not run in that mode unless the
// operator has said, in the configuration, that losing messages is
// acceptable.

func TestPubSub_Destination_RequiresOptIn(t *testing.T) {
	host, port := test.RedisAddr(t)
	ctx := context.Background()
	dst := Connector.NewDestination()
	cfg := map[string]string{
		config.KeyHost: host, config.KeyPort: port,
		config.KeyRedisKey: test.UniqueKey(t), config.KeyMode: string(config.ModePubSub),
	}

	err := test.ConfigureDestination(ctx, dst, cfg)
	if err == nil {
		// Before the fix: Configure and Open succeed and Write reports both
		// records written although PUBLISH reached no subscriber.
		if err = dst.Open(ctx); err == nil {
			var n int
			n, err = dst.Write(ctx, []opencdc.Record{rawRecord("m1"), rawRecord("m2")})
			t.Logf("Write returned n=%d err=%v", n, err)
		}
		_ = dst.Teardown(ctx)
	}
	if got := codes.Of(err); got != codes.PubSubLossNotAccepted {
		t.Fatalf("want error code %s, got %q (err: %v)", codes.PubSubLossNotAccepted, got, err)
	}
}

func TestPubSub_Source_RequiresOptIn(t *testing.T) {
	host, port := test.RedisAddr(t)
	ctx := context.Background()
	src := Connector.NewSource()
	// mode is not set: pubsub is the default
	cfg := map[string]string{config.KeyHost: host, config.KeyPort: port, config.KeyRedisKey: test.UniqueKey(t)}

	err := test.ConfigureSource(ctx, src, cfg)
	if err == nil {
		// Before the fix: the source subscribes; what was published before
		// (or while it is down) never arrives, and nothing says so.
		_, _ = test.RedisConn(t).Do("PUBLISH", cfg[config.KeyRedisKey], "published-while-down")
		if err = src.Open(ctx, nil); err == nil {
			readCtx, cancel := context.WithTimeout(ctx, time.Second)
			_, err = src.Read(readCtx)
			cancel()
			t.Logf("Read returned err=%v", err)
		}
		_ = src.Teardown(ctx)
	}
	if got := codes.Of(err); got != codes.PubSubLossNotAccepted {
		t.Fatalf("want error code %s, got %q (err: %v)", codes.PubSubLossNotAccepted, got, err)
	}
}

func TestPubSub_WithOptIn_RoundTrip(t *testing.T) {
	host, port := test.RedisAddr(t)
	ctx := context.Background()
	channel := test.UniqueKey(t)
	cfg := map[string]string{
		config.KeyHost: host, config.KeyPort: port, config.KeyRedisKey: channel,
		config.KeyMode: string(config.ModePubSub), config.KeyPubSubAllowMessageLoss: "true",
	}

	src := Connector.NewSource()
	if err := test.ConfigureSource(ctx, src, cfg); err != nil {
		t.Fatal(err)
	}
	if err := src.Open(ctx, nil); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = src.Teardown(ctx) }()
	waitForSubscriber(t, channel)

	dst := Connector.NewDestination()
	if err := test.ConfigureDestination(ctx, dst, cfg); err != nil {
		t.Fatal(err)
	}
	if err := dst.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dst.Teardown(ctx) }()
	if _, err := dst.Write(ctx, []opencdc.Record{rawRecord("hello")}); err != nil {
		t.Fatal(err)
	}

	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rec, err := src.Read(readCtx)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(rec.Payload.After.Bytes()); got != "hello" {
		t.Fatalf("want payload hello, got %q", got)
	}
}

func rawRecord(payload string) opencdc.Record {
	return opencdc.Record{Operation: opencdc.OperationCreate, Payload: opencdc.Change{After: opencdc.RawData(payload)}}
}

func waitForSubscriber(t *testing.T, channel string) {
	t.Helper()
	conn := test.RedisConn(t)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		vals, err := redis.Values(conn.Do("PUBSUB", "NUMSUB", channel))
		if err == nil && len(vals) == 2 {
			if n, _ := redis.Int(vals[1], nil); n > 0 {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no subscriber on %s", channel)
}
