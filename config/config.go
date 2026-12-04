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

// Package config holds the configuration shared by the Redis source and
// destination. The parameter names are the ones the connector has always
// used (redis.host, redis.key, mode, ...), so existing pipeline
// configurations keep working unchanged.
package config

import (
	"context"
	"fmt"

	"github.com/gomodule/redigo/redis"
)

// Names of the configuration parameters, as they appear in a pipeline
// configuration.
const (
	KeyHost          = "redis.host"
	KeyPort          = "redis.port"
	KeyRedisKey      = "redis.key"
	KeyDatabase      = "redis.database"
	KeyUsername      = "redis.username"
	KeyPassword      = "redis.password"
	KeyMode          = "mode"
	KeyPollingPeriod = "pollingPeriod"
)

// Mode is the Redis data type the connector reads or writes. It cannot be
// derived from the key at runtime: a Pub/Sub channel has no key type, and a
// channel may share its name with a key of any type.
type Mode string

const (
	ModePubSub Mode = "pubsub"
	ModeStream Mode = "stream"
)

// Config is the configuration shared by the source and the destination.
type Config struct {
	// Host is the Redis host to connect to.
	Host string `json:"redis.host" default:"localhost"`
	// Port is the Redis port to connect to.
	Port string `json:"redis.port" default:"6379"`
	// RedisKey is the stream key (mode stream) or the channel name (mode
	// pubsub). In stream mode the key must not exist or be a stream
	// (`TYPE <key>` returns none or stream).
	RedisKey string `json:"redis.key" validate:"required"`
	// Database is the Redis database number to select.
	Database int `json:"redis.database" default:"0"`
	// Username is used to authenticate (Redis 6 ACL). Empty means no username.
	Username string `json:"redis.username"`
	// Password is used to authenticate. Empty means no authentication.
	Password string `json:"redis.password"`
	// Mode is the Redis data type to use: pubsub or stream.
	Mode Mode `json:"mode" default:"pubsub" validate:"inclusion=pubsub|stream"`
}

// Validate checks the values the parameter validations cannot express.
func (c Config) Validate() error {
	if c.Database < 0 {
		return fmt.Errorf("%q must not be negative, got %d", KeyDatabase, c.Database)
	}
	return nil
}

// Dial opens a connection to the configured Redis server and selects the
// configured database.
func (c Config) Dial(ctx context.Context) (redis.Conn, error) {
	opts := []redis.DialOption{redis.DialDatabase(c.Database)}
	if c.Password != "" {
		opts = append(opts, redis.DialPassword(c.Password))
	}
	if c.Username != "" {
		opts = append(opts, redis.DialUsername(c.Username))
	}
	conn, err := redis.DialContext(ctx, "tcp", c.Host+":"+c.Port, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect redis client: %w", err)
	}
	return conn, nil
}
