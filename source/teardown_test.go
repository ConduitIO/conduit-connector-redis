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

package source

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/conduitio/conduit-connector-redis/codes"
	"github.com/conduitio/conduit-connector-redis/config"
	"github.com/conduitio/conduit-connector-redis/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// These tests run the source behind the SDK's real middleware
// (sdk.SourceWithMiddleware), the way Conduit runs it. Since SDK v0.18.4
// Teardown cancels the Open ctx and every Read, waits for them to return, and
// when they do not within 30s returns sdk.source.reader_not_stopped and skips
// the connector's own Teardown, so a connector that cannot be interrupted
// leaks its connection and goroutines. Each case below hangs forever, and the
// test fails, if the code under test cannot be interrupted.

const teardownBound = 5 * time.Second

func newMiddlewareSource(t *testing.T, host, port string, mode config.Mode, extra ...string) sdk.Source {
	t.Helper()
	cfg := map[string]string{
		config.KeyHost: host, config.KeyPort: port, config.KeyRedisKey: "k", config.KeyMode: string(mode),
		config.KeyPubSubAllowMessageLoss: "true", config.KeyPollingPeriod: "10ms",
	}
	for i := 0; i+1 < len(extra); i += 2 {
		cfg[extra[i]] = extra[i+1]
	}
	src := NewSource()
	require.NoError(t, test.ConfigureSource(context.Background(), src, cfg))
	return src
}

// within fails the test unless fn returns within d, and returns its error.
func within(t *testing.T, d time.Duration, what string, fn func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		t.Fatalf("%s did not return within %s", what, d)
		return nil
	}
}

// redisFor returns the address of a Redis server for mode: pub/sub runs on
// miniredis, whose connection count shows that Teardown closed the connection.
// Stream polling needs INFO replication, which miniredis does not implement
// (the poll fails at once and nothing is left blocked), so it runs on the real
// server at REDIS_ADDR.
func redisFor(t *testing.T, mode config.Mode) (addr string, mr *miniredis.Miniredis) {
	t.Helper()
	if mode == config.ModePubSub {
		mr = miniredis.RunT(t)
		return mr.Addr(), mr
	}
	host, port := test.RedisAddr(t)
	return net.JoinHostPort(host, port), nil
}

func TestTeardown_WhileReadBlocked(t *testing.T) {
	for _, mode := range []config.Mode{config.ModeStream, config.ModePubSub} {
		t.Run(string(mode), func(t *testing.T) {
			noLeaks(t)
			addr, mr := redisFor(t, mode)
			host, port := splitAddr(t, addr)
			src := newMiddlewareSource(t, host, port, mode, config.KeyRedisKey, test.UniqueKey(t))

			require.NoError(t, src.Open(context.Background(), nil))
			readErr := make(chan error, 1)
			go func() {
				_, err := src.Read(context.Background())
				readErr <- err
			}()
			time.Sleep(200 * time.Millisecond) // let Read block on the empty stream or channel
			select {
			case err := <-readErr:
				t.Fatalf("Read returned before Teardown (the test would not exercise a blocked Read): %v", err)
			default:
			}

			require.NoError(t, within(t, teardownBound, "Teardown", func() error { return src.Teardown(context.Background()) }))
			select {
			case err := <-readErr:
				require.Error(t, err, "a Read blocked at Teardown must fail, not return a record")
			case <-time.After(teardownBound):
				t.Fatal("Read did not return after Teardown")
			}
			if mr != nil {
				require.Eventually(t, func() bool { return mr.CurrentConnectionCount() == 0 }, teardownBound, 10*time.Millisecond,
					"Teardown must close the connection to Redis")
			}
		})
	}
}

// TestTeardown_ServerStopsAnswering freezes the connection to Redis (it stays
// open, nothing arrives) while the source polls or waits for a message. The
// round trip in flight must end when Teardown cancels the context; a plain
// blocking Do or Receive waits for the server for ever.
func TestTeardown_ServerStopsAnswering(t *testing.T) {
	for _, mode := range []config.Mode{config.ModeStream, config.ModePubSub} {
		t.Run(string(mode), func(t *testing.T) {
			noLeaks(t)
			target, _ := redisFor(t, mode)
			proxy := test.NewFreezableProxy(t, target)
			host, port := splitAddr(t, proxy.Addr)
			src := newMiddlewareSource(t, host, port, mode, config.KeyRedisKey, test.UniqueKey(t))

			require.NoError(t, src.Open(context.Background(), nil))
			readErr := make(chan error, 1)
			go func() {
				_, err := src.Read(context.Background())
				readErr <- err
			}()
			time.Sleep(200 * time.Millisecond)
			proxy.Freeze()
			time.Sleep(300 * time.Millisecond) // a stream poll is now waiting for its reply
			select {
			case err := <-readErr:
				t.Fatalf("Read returned before Teardown (the test would not exercise a blocked round trip): %v", err)
			default:
			}

			require.NoError(t, within(t, teardownBound, "Teardown", func() error { return src.Teardown(context.Background()) }))
			select {
			case err := <-readErr:
				require.Error(t, err)
			case <-time.After(teardownBound):
				t.Fatal("Read did not return after Teardown")
			}
		})
	}
}

// TestTeardown_WhileOpenBlocked: the server accepts the connection and never
// answers, so Open waits for a reply (TYPE in stream mode, AUTH when a
// password is set). Teardown cancels the Open ctx; Open must return and
// Teardown must not hang.
func TestTeardown_WhileOpenBlocked(t *testing.T) {
	for _, tt := range []struct {
		name     string
		mode     config.Mode
		password string
	}{
		{"stream TYPE", config.ModeStream, ""},
		{"stream AUTH", config.ModeStream, "secret"},
		{"pubsub AUTH", config.ModePubSub, "secret"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			noLeaks(t)
			host, port := splitAddr(t, test.BlackHole(t))
			var extra []string
			if tt.password != "" {
				extra = []string{config.KeyPassword, tt.password}
			}
			src := newMiddlewareSource(t, host, port, tt.mode, extra...)

			openErr := make(chan error, 1)
			go func() { openErr <- src.Open(context.Background(), nil) }()
			time.Sleep(200 * time.Millisecond) // Open is now waiting for the server

			require.NoError(t, within(t, teardownBound, "Teardown", func() error { return src.Teardown(context.Background()) }))
			select {
			case err := <-openErr:
				require.Error(t, err, "Open must fail when Teardown cancels it")
			case <-time.After(teardownBound):
				t.Fatal("Open did not return after Teardown")
			}
		})
	}
}

// TestOpen_FailedOpenThenSecondOpen: an Open that fails after the connection
// is up closes the connection, Teardown on the instance that never opened is
// a no-op, and a second Open on the same instance works.
func TestOpen_FailedOpenThenSecondOpen(t *testing.T) {
	noLeaks(t)
	mr := miniredis.RunT(t)
	src := newMiddlewareSource(t, mr.Host(), mr.Port(), config.ModeStream)

	require.NoError(t, mr.Set("k", "not a stream"))
	err := src.Open(context.Background(), nil)
	require.Error(t, err)
	require.Equal(t, codes.KeyWrongType, codes.Of(err), "got %v", err)
	require.Eventually(t, func() bool { return mr.CurrentConnectionCount() == 0 }, teardownBound, 10*time.Millisecond,
		"a failed Open must close the connection it dialled")

	mr.Del("k")
	require.NoError(t, src.Open(context.Background(), nil), "second Open on the same instance")
	require.NoError(t, src.Teardown(context.Background()))
	require.Error(t, src.Open(context.Background(), nil), "Open after Teardown must fail")
	require.Eventually(t, func() bool { return mr.CurrentConnectionCount() == 0 }, teardownBound, 10*time.Millisecond)
}

// TestTeardown_WithoutOpen: Teardown on an instance that never opened is a
// no-op and does not touch a nil iterator.
func TestTeardown_WithoutOpen(t *testing.T) {
	src := newMiddlewareSource(t, "127.0.0.1", "1", config.ModeStream)
	require.NoError(t, src.Teardown(context.Background()))
}

func splitAddr(t *testing.T, addr string) (host, port string) {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	return host, port
}

// noLeaks fails the test if it leaves a goroutine running. The check is a
// Cleanup registered before the test creates its servers, so it runs after
// theirs and sees only what the code under test left behind.
func noLeaks(t *testing.T) {
	t.Helper()
	opt := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, opt) })
}
