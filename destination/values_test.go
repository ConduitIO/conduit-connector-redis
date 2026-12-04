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

package destination

import (
	"context"
	"testing"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/rafaeljusto/redigomock"
	"github.com/stretchr/testify/assert"
)

func TestPayloadToStreamArgs(t *testing.T) {
	args, err := payloadToStreamArgs([]byte(`{"b":"2","a":1.50,"c":true}`), false)
	assert.NoError(t, err)
	// payload order, values as sent
	assert.Equal(t, []interface{}{"b", "2", "a", "1.50", "c", "true"}, args)

	for _, bad := range []string{``, `[]`, `"x"`, `{}`, `{"a":"1"} {"b":"2"}`, `{"a":`} {
		_, err := payloadToStreamArgs([]byte(bad), false)
		assert.Error(t, err, bad)
	}
}

// A record without a payload (a delete) used to panic on a nil Data (pub/sub)
// or fail with an uncoded error (stream). Both are refused with
// REDIS_VALUE_UNSUPPORTED, and nothing is sent to Redis.
func TestWrite_NoPayload(t *testing.T) {
	for _, mode := range []config.Mode{config.ModeStream, config.ModePubSub} {
		t.Run(string(mode), func(t *testing.T) {
			conn := redigomock.NewConn() // any command not expected is an error
			d := Destination{client: conn, config: Config{Config: config.Config{Mode: mode, RedisKey: "k"}}}
			n, err := d.Write(context.Background(), []opencdc.Record{{Operation: opencdc.OperationDelete}})
			assert.Equal(t, 0, n)
			assert.Equal(t, codes.ValueUnsupported, codes.Of(err), "%v", err)
		})
	}
}

func TestFindInvalidEscape(t *testing.T) {
	for in, bad := range map[string]bool{
		`{"a":"\\ud800"}`:              false, // escaped backslash, then text
		`{"a":"\ud83d\ude00"}`:         false,
		`{"\ud800":"x"}`:               true,
		`{"a":"\\ufffd\ud800"}`:        true,
		`{"a":"\udc00\ud800"}`:         true,
		`{"a":"\ud800\ud800\udc00"}`:   true,
		`{"a":"\ud800"}`:               true,
		`{"a":1,"b":[{"c":"\ud800"}]}`: true,
	} {
		_, err := findInvalidEscape([]byte(in))
		assert.Equal(t, bad, err != nil, in)
	}
}
