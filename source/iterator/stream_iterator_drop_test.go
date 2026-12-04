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

package iterator

import (
	"context"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/gomodule/redigo/redis"
)

// TestStreamIterator_ConnectionDropped kills the iterator's connection on the
// server and checks that Next only ever returns an error afterwards, never a
// zero-value record with a nil error (invariant 6). Before the fix, the
// closed buffer and Dying() were ready together and select picked the closed
// buffer about three times in four.
func TestStreamIterator_ConnectionDropped(t *testing.T) {
	const drops = 40
	for n := 0; n < drops; n++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		conn := test.RedisConn(t)
		id, err := redis.Int64(conn.Do("CLIENT", "ID"))
		if err != nil {
			t.Fatalf("client id: %v", err)
		}
		key := test.UniqueKey(t)
		it, err := NewStreamIterator(ctx, conn, key, 10*time.Millisecond, nil, StreamOptions{})
		if err != nil {
			t.Fatalf("new iterator: %v", err)
		}
		if _, err := redis.Int64(test.RedisConn(t).Do("CLIENT", "KILL", "ID", id)); err != nil {
			t.Fatalf("client kill: %v", err)
		}
		for call := 0; call < 5; call++ {
			rec, err := it.Next(ctx)
			if err == nil {
				t.Fatalf("drop %d, Next call %d returned a record (position %q) and a nil error; it must return an error", n, call, rec.Position)
			}
		}
		cancel()
		_ = it.Stop()
	}
}
