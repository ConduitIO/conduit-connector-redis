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
	"slices"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
)

// Entries removed from a stream before the source read them must stop the
// source with a coded error, not be skipped (invariant 3). These tests run
// against a real Redis server: miniredis does not keep entries-added or
// max-deleted-entry-id.

func requireCode(t *testing.T, err error, want ...string) {
	t.Helper()
	if got := codes.Of(err); !slices.Contains(want, got) {
		t.Fatalf("want error code %v, got %q (err: %v)", want, got, err)
	}
}

func TestStreamGap_TrimmedWhileStopped(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 10))

	src := openStreamSource(t, key, nil, nil)
	got, err := readStream(src, 3, 5*time.Second)
	stopStreamSource(t, src)
	if err != nil || !slices.Equal(got, streamIDs(1, 3)) {
		t.Fatalf("first run: got %v, err %v", got, err)
	}

	// While the source is stopped, the producer caps the stream: 4-0..8-0
	// are trimmed before the source read them.
	if _, err := conn.Do("XTRIM", key, "MAXLEN", 2); err != nil {
		t.Fatal(err)
	}

	src = openStreamSource(t, key, opencdc.Position("3-0"), nil)
	defer stopStreamSource(t, src)
	got, err = readStream(src, 2, 2*time.Second)
	t.Logf("resumed at 3-0 after XTRIM MAXLEN 2: read %v, err %v", got, err)
	if len(got) != 0 {
		t.Errorf("read %v past the trimmed entries 4-0..8-0", got)
	}
	// Unverifiable, not a gap with a count: after a restart the source does
	// not know how many entries were added up to its position.
	requireCode(t, err, codes.StreamGapUnverifiable)
}

func TestStreamGap_TrimmedWhileRunning(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 3))

	src := openStreamSource(t, key, nil, nil)
	defer stopStreamSource(t, src)
	got, err := readStream(src, 3, 5*time.Second)
	if err != nil || !slices.Equal(got, streamIDs(1, 3)) {
		t.Fatalf("got %v, err %v", got, err)
	}

	// The producer outruns the source on a stream capped at 5 entries.
	xaddAtomically(t, conn, key, streamIDs(4, 20), "MAXLEN", 5)

	got, err = readStream(src, 17, 2*time.Second)
	t.Logf("after 4-0..20-0 with MAXLEN 5: read %v, err %v", got, err)
	if len(got) != 0 {
		t.Errorf("read %v past the trimmed entries 4-0..15-0", got)
	}
	requireCode(t, err, codes.StreamGap)
}

func TestStreamGap_XDELUnreadEntry(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 2))

	src := openStreamSource(t, key, nil, nil)
	defer stopStreamSource(t, src)
	if got, err := readStream(src, 2, 5*time.Second); err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}

	if err := conn.Send("MULTI"); err != nil {
		t.Fatal(err)
	}
	for _, id := range streamIDs(3, 5) {
		_ = conn.Send("XADD", key, id, "n", id)
	}
	_ = conn.Send("XDEL", key, "3-0")
	if _, err := conn.Do("EXEC"); err != nil {
		t.Fatal(err)
	}

	got, err := readStream(src, 2, 2*time.Second)
	t.Logf("after XADD 3-0..5-0 and XDEL 3-0: read %v, err %v", got, err)
	if len(got) != 0 {
		t.Errorf("read %v past the deleted entry 3-0", got)
	}
	requireCode(t, err, codes.StreamGap)
}

// Trimming entries the source has already read is normal for a capped
// stream and must not stop it.
func TestStreamGap_TrimmedReadEntriesOnly(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 5))

	src := openStreamSource(t, key, nil, nil)
	defer stopStreamSource(t, src)
	if got, err := readStream(src, 5, 5*time.Second); err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}
	// 1-0..5-0 (all read) are trimmed away, including the position's entry
	xaddAtomically(t, conn, key, streamIDs(6, 7), "MAXLEN", 2)

	got, err := readStream(src, 2, 5*time.Second)
	if err != nil || !slices.Equal(got, streamIDs(6, 7)) {
		t.Fatalf("got %v, err %v", got, err)
	}
}

// After a restart the position's entry is still in the stream: older,
// already-read entries were trimmed, nothing unread was.
func TestStreamGap_TrimmedReadEntriesWhileStopped(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 10))
	if _, err := conn.Do("XTRIM", key, "MAXLEN", 7); err != nil { // keeps 4-0..10-0
		t.Fatal(err)
	}

	src := openStreamSource(t, key, opencdc.Position("5-0"), nil)
	defer stopStreamSource(t, src)
	got, err := readStream(src, 5, 5*time.Second)
	if err != nil || !slices.Equal(got, streamIDs(6, 10)) {
		t.Fatalf("got %v, err %v", got, err)
	}
}

func TestStreamGap_AllowGap(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 10))
	if _, err := conn.Do("XTRIM", key, "MAXLEN", 2); err != nil {
		t.Fatal(err)
	}

	src := openStreamSource(t, key, opencdc.Position("3-0"), map[string]string{"stream.allowGap": "true"})
	defer stopStreamSource(t, src)
	got, err := readStream(src, 2, 5*time.Second)
	if err != nil || !slices.Equal(got, streamIDs(9, 10)) {
		t.Fatalf("with stream.allowGap: got %v, err %v", got, err)
	}
}

func TestStreamGap_InvalidPosition(t *testing.T) {
	host, port := test.RedisAddr(t)
	src := Connector.NewSource()
	ctx := t.Context()
	cfg := map[string]string{"redis.host": host, "redis.port": port, "redis.key": test.UniqueKey(t), "mode": "stream"}
	if err := test.ConfigureSource(ctx, src, cfg); err != nil {
		t.Fatal(err)
	}
	err := src.Open(ctx, opencdc.Position("mychannel_1700000000000000000"))
	defer func() { _ = src.Teardown(ctx) }()
	requireCode(t, err, codes.PositionInvalid)
}
