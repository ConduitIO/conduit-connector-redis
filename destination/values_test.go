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

// A record without a payload (a delete) used to panic on a nil Data.
func TestWrite_NoPayload(t *testing.T) {
	conn := redigomock.NewConn()
	d := Destination{client: conn, config: Config{Config: config.Config{Mode: config.ModeStream, RedisKey: "k"}}}
	n, err := d.Write(context.Background(), []opencdc.Record{{Operation: opencdc.OperationDelete}})
	assert.Equal(t, 0, n)
	assert.ErrorContains(t, err, "invalid payload")
}
