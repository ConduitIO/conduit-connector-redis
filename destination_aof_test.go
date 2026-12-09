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
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/gomodule/redigo/redis"
)

// Redis acknowledges XADD from memory. The destination issues WAITAOF after
// each batch and refuses to open on a server that cannot confirm a write
// reached disk. These tests run against real redis:7 (7.4) containers with
// the append-only file on and off, and kill -9 the server.

func openAOFDestination(t *testing.T, node test.Node, key string, extra map[string]string) (sdk.Destination, error) {
	t.Helper()

	cfg := map[string]string{
		config.KeyHost: node.Host, config.KeyPort: node.Port, config.KeyRedisKey: key,
		config.KeyMode: string(config.ModeStream),
	}
	for k, v := range extra {
		cfg[k] = v
	}

	ctx := context.Background()
	dst := Connector.NewDestination()

	if err := test.ConfigureDestination(ctx, dst, cfg); err != nil {
		t.Fatalf("configure destination: %v", err)
	}

	err := dst.Open(ctx)
	t.Cleanup(func() { _ = dst.Teardown(context.Background()) })

	return dst, err
}

func records(n int) []opencdc.Record {
	recs := make([]opencdc.Record, n)
	for i := range recs {
		recs[i] = opencdc.Record{
			Operation: opencdc.OperationCreate,
			Payload:   opencdc.Change{After: opencdc.RawData(fmt.Sprintf(`{"n":"%d"}`, i))},
		}
	}

	return recs
}

func TestDestinationAOF_RefusesServerWithoutAOF(t *testing.T) {
	node := test.RedisStandalone(t) // appendonly no
	key := test.UniqueKey(t)

	_, err := openAOFDestination(t, node, key, nil)
	if got := codes.Of(err); got != codes.AOFOff {
		t.Fatalf("Open on a server without an append-only file: code %q, err %v", got, err)
	}

	// The loudly named opt-in acknowledges from memory: a kill -9 loses what
	// was acknowledged.
	dst, err := openAOFDestination(t, node, key, map[string]string{"stream.acceptUnsyncedWrites": "true"})
	if err != nil {
		t.Fatalf("Open with stream.acceptUnsyncedWrites: %v", err)
	}

	n, err := dst.Write(context.Background(), records(20))
	if err != nil || n != 20 {
		t.Fatalf("Write = %d, %v", n, err)
	}

	node.Kill(t)
	node.Start(t)

	length, err := redis.Int(node.Conn(t).Do("XLEN", key))
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("with stream.acceptUnsyncedWrites on a server without AOF: 20 acknowledged, %d present after kill -9", length)

	if length != 0 {
		t.Fatalf("expected the acknowledged entries to be lost without an append-only file, got %d; the premise of this test failed", length)
	}
}

// With appendfsync everysec Redis fsyncs once a second, so a batch it has
// acknowledged can still be lost to an operating system or power failure. The
// destination issues WAITAOF 1 0 after every batch, which makes the server fsync
// before the batch is acknowledged. A kill -9 of the Redis process cannot show
// the difference (the kernel keeps what write() handed it), so this test
// checks what can be observed: one WAITAOF per acknowledged batch (the server's
// command statistics), and that every acknowledged entry is present after the
// process is killed.
func TestDestinationAOF_AcknowledgedBatchSurvivesKill(t *testing.T) {
	node := test.RedisStandaloneWith(t, "--appendonly", "yes", "--appendfsync", "everysec")
	key := test.UniqueKey(t)

	dst, err := openAOFDestination(t, node, key, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	waitsAtOpen := waitAOFCalls(t, node)
	total := 0

	for range 5 {
		n, err := dst.Write(context.Background(), records(40))
		if err != nil || n != 40 {
			t.Fatalf("Write = %d, %v", n, err)
		}

		total += n
	}

	if got := waitAOFCalls(t, node) - waitsAtOpen; got != 5 {
		t.Fatalf("%d WAITAOF calls for 5 acknowledged batches, want 5: a batch was acknowledged without waiting for the sync", got)
	}

	node.Kill(t)
	node.Start(t)

	length, err := redis.Int(node.Conn(t).Do("XLEN", key))
	if err != nil {
		t.Fatal(err)
	}

	if length != total {
		t.Fatalf("%d entries acknowledged, %d present after kill -9", total, length)
	}
}

// waitAOFCalls returns how many WAITAOF commands the server has executed.
func waitAOFCalls(t *testing.T, node test.Node) int {
	t.Helper()

	info, err := redis.String(node.Conn(t).Do("INFO", "commandstats"))
	if err != nil {
		t.Fatal(err)
	}

	for _, line := range strings.Split(info, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "cmdstat_waitaof:calls="); ok {
			n, _, _ := strings.Cut(rest, ",")
			c, err := strconv.Atoi(n)
			if err != nil {
				t.Fatal(err)
			}

			return c
		}
	}

	return 0
}

func TestDestinationAOF_Unsupported(t *testing.T) {
	// Redis before 7.2 has no WAITAOF: the destination cannot confirm
	// durability and refuses (the same code and opt-in).
	node := test.RedisStandaloneImage(t, "redis:7.0", "--appendonly", "yes")

	_, err := openAOFDestination(t, node, test.UniqueKey(t), nil)
	if got := codes.Of(err); got != codes.AOFOff {
		t.Fatalf("Open on redis 7.0: code %q, err %v", got, err)
	}
}

// A batch that fails partway acknowledges the records before the failure, and
// those must be synced like any other: the destination issues WAITAOF for the
// written prefix before it returns n (the reviewer saw n=1 with only an XADD in
// MONITOR).
func TestDestinationAOF_PartialBatchSyncsTheWrittenPrefix(t *testing.T) {
	node := test.RedisStandaloneWith(t, "--appendonly", "yes", "--appendfsync", "everysec")
	key := test.UniqueKey(t)

	dst, err := openAOFDestination(t, node, key, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	before := waitAOFCalls(t, node)

	recs := records(4)
	recs[2].Payload.After = opencdc.RawData(`{"nested":{"a":1}}`) // refused: REDIS_VALUE_UNSUPPORTED

	n, err := dst.Write(context.Background(), recs)
	if got := codes.Of(err); got != codes.ValueUnsupported {
		t.Fatalf("Write error code %q (%v), want %s", got, err, codes.ValueUnsupported)
	}

	if n != 2 {
		t.Fatalf("n = %d, want the 2 records before the failure", n)
	}

	if got := waitAOFCalls(t, node) - before; got != 1 {
		t.Fatalf("%d WAITAOF calls for the partial batch, want 1: the acknowledged prefix was not synced", got)
	}
}

// If the prefix cannot be synced, nothing is acknowledged.
func TestDestinationAOF_PartialBatchNackedWhenSyncFails(t *testing.T) {
	node := test.RedisStandaloneWith(t, "--appendonly", "yes")
	key := test.UniqueKey(t)

	dst, err := openAOFDestination(t, node, key, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// AOF turned off under the running destination: WAITAOF now fails.
	if _, err := node.Conn(t).Do("CONFIG", "SET", "appendonly", "no"); err != nil {
		t.Fatal(err)
	}

	recs := records(4)
	recs[2].Payload.After = opencdc.RawData(`{"nested":{"a":1}}`)

	n, err := dst.Write(context.Background(), recs)
	if n != 0 || codes.Of(err) != codes.AOFOff {
		t.Fatalf("Write = %d, %v (code %q); want 0 and %s: a prefix that cannot be synced must not be acknowledged",
			n, err, codes.Of(err), codes.AOFOff)
	}
}

func TestDestinationAOF_RefusesReplica(t *testing.T) {
	_, replica := test.RedisPair(t)

	_, err := openAOFDestination(t, replica, test.UniqueKey(t), map[string]string{"stream.acceptUnsyncedWrites": "true"})
	if got := codes.Of(err); got != codes.DestinationReplica {
		t.Fatalf("Open on a replica: code %q, err %v", got, err)
	}
}

func TestDestinationAOF_SyncTimeoutBelowOneMillisecondRefused(t *testing.T) {
	// WAITAOF blocks forever on a timeout of 0, which is what a sub-millisecond
	// duration truncates to.
	for _, v := range []string{"0s", "500us", "-1s"} {
		dst := Connector.NewDestination()
		cfg := map[string]string{
			config.KeyHost: "localhost", config.KeyPort: "6379", config.KeyRedisKey: "k",
			config.KeyMode: string(config.ModeStream), "stream.syncTimeout": v,
		}

		if err := test.ConfigureDestination(context.Background(), dst, cfg); err == nil {
			t.Errorf("stream.syncTimeout %s was accepted", v)
		}
	}
}
