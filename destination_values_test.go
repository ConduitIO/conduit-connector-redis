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
	"slices"
	"testing"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/gomodule/redigo/redis"
)

// The stream destination must write each payload value exactly as it is in
// the record, or refuse the record with a coded error (invariant 6). These
// tests write through the destination to a real Redis server and read the
// entry back with XRANGE.

// writeToStream writes one record with payload to a new stream through the
// destination, and returns the stream entry's field/value pairs (nil if
// nothing was written) and the Write error.
func writeToStream(t *testing.T, payload []byte, extra map[string]string) ([]string, error) {
	t.Helper()
	host, port := test.RedisAddr(t)
	key := test.UniqueKey(t)
	conn := test.RedisConn(t)
	_, _ = conn.Do("DEL", key)

	cfg := map[string]string{
		config.KeyHost: host, config.KeyPort: port, config.KeyRedisKey: key,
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
	if err := dst.Open(ctx); err != nil {
		t.Fatalf("open destination: %v", err)
	}
	defer func() { _ = dst.Teardown(ctx) }()

	_, werr := dst.Write(ctx, []opencdc.Record{{
		Operation: opencdc.OperationCreate,
		Payload:   opencdc.Change{After: opencdc.RawData(payload)},
	}})

	entries, err := redis.Values(conn.Do("XRANGE", key, "-", "+"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		return nil, werr
	}
	fields, err := redis.Strings(entries[0].([]interface{})[1], nil)
	if err != nil {
		t.Fatal(err)
	}
	return fields, werr
}

// requireValueUnsupported fails the test unless err has the code
// REDIS_VALUE_UNSUPPORTED.
func requireValueUnsupported(t *testing.T, err error) {
	t.Helper()
	if got := codes.Of(err); got != codes.ValueUnsupported {
		t.Fatalf("want error code %s, got %q (err: %v)", codes.ValueUnsupported, got, err)
	}
}

func TestDestinationValues_ScalarsExact(t *testing.T) {
	payload := `{"s":"x","big":12345678901234567890,"ten":10000000,"f":0.1,"e":1e3,"neg":-7,"t":true,"no":false}`
	got, err := writeToStream(t, []byte(payload), nil)
	t.Logf("wrote %s, stored %q, err %v", payload, got, err)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"s", "x", "big", "12345678901234567890", "ten", "10000000", "f", "0.1", "e", "1e3", "neg", "-7", "t", "true", "no", "false"}
	if !slices.Equal(got, want) {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

func TestDestinationValues_NestedAndNull(t *testing.T) {
	for _, payload := range []string{`{"obj":{"a":1}}`, `{"arr":[1,2]}`, `{"z":null}`} {
		got, err := writeToStream(t, []byte(payload), nil)
		t.Logf("wrote %s, stored %q, err %v", payload, got, err)
		if got != nil {
			t.Errorf("%s: stored %q", payload, got)
		}
		requireValueUnsupported(t, err)
	}
}

func TestDestinationValues_WriteNestedAsJSON(t *testing.T) {
	payload := `{"obj":{ "a" : 1 },"arr":[1, "x"],"z":null}`
	got, err := writeToStream(t, []byte(payload), map[string]string{"stream.writeNestedAsJSON": "true"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"obj", `{"a":1}`, "arr", `[1,"x"]`, "z", "null"}
	if !slices.Equal(got, want) {
		t.Fatalf("stored %q, want %q", got, want)
	}
}

func TestDestinationValues_DuplicateField(t *testing.T) {
	got, err := writeToStream(t, []byte(`{"a":"1","a":"2"}`), nil)
	t.Logf("stored %q, err %v", got, err)
	if got != nil {
		t.Errorf("stored %q", got)
	}
	requireValueUnsupported(t, err)
}

func TestDestinationValues_InvalidUTF8(t *testing.T) {
	got, err := writeToStream(t, []byte("{\"b\":\"\xff\xfex\"}"), nil)
	t.Logf("stored %q, err %v", got, err)
	if got != nil {
		t.Errorf("stored %q", got)
	}
	requireValueUnsupported(t, err)
}

func TestDestinationValues_InvalidEscape(t *testing.T) {
	got, err := writeToStream(t, []byte(`{"c":"\ud800"}`), nil)
	t.Logf("stored %q, err %v", got, err)
	if got != nil {
		t.Errorf("stored %q", got)
	}
	requireValueUnsupported(t, err)

	// a field NAME with an invalid escape is refused too (it used to be
	// written as U+FFFD)
	got, err = writeToStream(t, []byte(`{"\ud800":"x"}`), nil)
	if got != nil {
		t.Errorf("name: stored %q", got)
	}
	requireValueUnsupported(t, err)

	// an escaped backslash followed by the text "ufffd" is not a U+FFFD
	// escape, so it must not offset a real lone surrogate (the old U+FFFD
	// counting heuristic let both of these through)
	for _, payload := range []string{`{"a":"\\ufffd\ud800"}`, `{"a":"\\uFFFD\ud800"}`, `{"a":"\udc00"}`, `{"a":"\ud800\u0041"}`} {
		got, err = writeToStream(t, []byte(payload), nil)
		if got != nil {
			t.Errorf("%s: stored %q", payload, got)
		}
		requireValueUnsupported(t, err)
	}

	// valid escapes are kept: a surrogate pair, an escaped backslash
	got, err = writeToStream(t, []byte(`{"p":"\ud83d\ude00","q":"\\ud800"}`), nil)
	if err != nil || !slices.Equal(got, []string{"p", "\U0001F600", "q", `\ud800`}) {
		t.Fatalf("stored %q, err %v", got, err)
	}

	// a real U+FFFD in the payload is kept
	got, err = writeToStream(t, []byte(`{"c":"\ufffd","d":"`+"\ufffd"+`"}`), nil)
	if err != nil || !slices.Equal(got, []string{"c", "\ufffd", "d", "\ufffd"}) {
		t.Fatalf("stored %q, err %v", got, err)
	}
}

// A stream-mode delete (no payload) is refused with REDIS_VALUE_UNSUPPORTED.
// It used to be refused with an uncoded "invalid json ... EOF" error.
func TestDestinationValues_DeleteIsCoded(t *testing.T) {
	host, port := test.RedisAddr(t)
	key := test.UniqueKey(t)
	conn := test.RedisConn(t)
	_, _ = conn.Do("DEL", key)

	for _, mode := range []string{"stream"} {
		dst := Connector.NewDestination()
		ctx := context.Background()
		cfg := map[string]string{
			config.KeyHost: host, config.KeyPort: port, config.KeyRedisKey: key, config.KeyMode: mode,
		}
		if err := test.ConfigureDestination(ctx, dst, cfg); err != nil {
			t.Fatal(err)
		}
		if err := dst.Open(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dst.Teardown(ctx) }()
		n, err := dst.Write(ctx, []opencdc.Record{{Operation: opencdc.OperationDelete}})
		if n != 0 {
			t.Errorf("Write returned n=%d", n)
		}
		requireValueUnsupported(t, err)
		if l, _ := redis.Int(conn.Do("EXISTS", key)); l != 0 {
			t.Errorf("a delete created the stream")
		}
	}
}
