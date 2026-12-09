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
	"net"
	"os"
	"testing"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/gomodule/redigo/redis"
)

// noWAITAOFAddrEnv is the address of a server that is not Redis 7.2 or Valkey
// and has no WAITAOF command (Dragonfly, in the compatible-systems job). The
// test skips without it; the job fails when the test did not run.
const noWAITAOFAddrEnv = "REDIS_NO_WAITAOF_ADDR"

// TestDestinationAOF_RefusesServerWithoutWAITAOF proves that a stream
// destination does not start on a server that cannot confirm a write reached
// disk, instead of acknowledging from memory.
//
// Invariant 1: the destination acknowledges an entry only after it is durably
// handled, and the only confirmation Redis gives is WAITAOF. A server that does
// not know the command (Dragonfly answers "unknown command") must stop Open with
// REDIS_AOF_OFF. That is why such a server is listed as unsupported in the
// README's compatible systems table: the connector refuses it, it does not
// degrade. stream.acceptUnsyncedWrites is the loudly named opt-in and is not
// used here.
func TestDestinationAOF_RefusesServerWithoutWAITAOF(t *testing.T) {
	addr := os.Getenv(noWAITAOFAddrEnv)
	if addr == "" {
		t.Skipf("%s is not set", noWAITAOFAddrEnv)
	}

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("%s=%q is not host:port: %v", noWAITAOFAddrEnv, addr, err)
	}

	node := test.Node{Name: "no-waitaof", Host: host, Port: port}

	// The premise: the server really has no WAITAOF. If it answers, this server
	// is not what the test is about and the test must say so.
	if _, err := redis.Values(node.Conn(t).Do("WAITAOF", 0, 0, 0)); err == nil {
		t.Fatalf("%s answers WAITAOF: the premise of this test (a server without it) does not hold", addr)
	}

	key := test.UniqueKey(t)

	_, err = openAOFDestination(t, node, key, nil)
	if got := codes.Of(err); got != codes.AOFOff {
		t.Fatalf("Open on a server without WAITAOF: code %q, err %v", got, err)
	}

	// Nothing was written on the way to the refusal.
	n, err := redis.Int(node.Conn(t).Do("EXISTS", key))
	if err != nil || n != 0 {
		t.Fatalf("EXISTS %s = %d, %v after a refused Open", key, n, err)
	}
}
