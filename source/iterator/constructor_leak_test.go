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

	"github.com/alicebob/miniredis/v2"
	"github.com/gomodule/redigo/redis"
	"github.com/rafaeljusto/redigomock"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// A constructor that fails must leave nothing running. The tomb starts a
// goroutine that lives until the context it was created with ends, and since
// SDK v0.18.4 the Open ctx lives until Teardown, so a goroutine left by a
// failed Open stays for the life of the pipeline.

func TestNewStreamIterator_FailedConstructorLeavesNothingRunning(t *testing.T) {
	opt := goleak.IgnoreCurrent()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // not before the check: the leak shows while ctx is alive

	conn := redigomock.NewConn()
	conn.Command("TYPE", "k").Expect("none")
	it, err := NewStreamIterator(ctx, conn, "k", time.Second, []byte("not-an-id"), StreamOptions{})
	require.Error(t, err)
	require.Nil(t, it)
	require.NoError(t, goleak.Find(opt))
}

func TestNewPubSubIterator_FailedConstructorLeavesNothingRunning(t *testing.T) {
	opt := goleak.IgnoreCurrent()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mr := miniredis.RunT(t)
	conn, err := redis.Dial("tcp", mr.Addr())
	require.NoError(t, err)
	require.NoError(t, conn.Close()) // SUBSCRIBE on a closed connection fails
	opt = goleak.IgnoreCurrent()
	it, err := NewPubSubIterator(ctx, conn, "k")
	require.Error(t, err)
	require.Nil(t, it)
	require.NoError(t, goleak.Find(opt))
}
