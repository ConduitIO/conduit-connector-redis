// Copyright © 2022 Meroxa, Inc. & Gophers Lab Technologies Pvt. Ltd.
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

package config

import (
	"testing"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/stretchr/testify/assert"
)

func TestConfig_Validate(t *testing.T) {
	assert.NoError(t, Config{RedisKey: "k", Mode: ModeStream}.Validate())
	assert.ErrorContains(t, Config{RedisKey: "k", Mode: ModeStream, Database: -1}.Validate(), `"redis.database" must not be negative`)
}

func TestConfig_Validate_PubSubRequiresOptIn(t *testing.T) {
	err := Config{RedisKey: "k", Mode: ModePubSub}.Validate()
	assert.Equal(t, codes.PubSubLossNotAccepted, codes.Of(err))
	assert.ErrorContains(t, err, `parameter "pubsub.allowMessageLoss"`)
	assert.NoError(t, Config{RedisKey: "k", Mode: ModePubSub, PubSubAllowMessageLoss: true}.Validate())
}
