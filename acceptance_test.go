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

package redis

import (
	"fmt"
	"math/rand"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.uber.org/goleak"
)

// TestAcceptance runs the SDK acceptance suite against a real Redis server
// (REDIS_ADDR). It used to run against miniredis, an in-memory fake that does
// not implement Redis' stream bookkeeping (XINFO, entries-added, trimming
// metadata) or persistence, so it could not show how the connector behaves
// against the server it is certified for.
func TestAcceptance(t *testing.T) { runAcceptance(t, false) }

// TestAcceptanceV2 runs suite v2 against the real server.
func TestAcceptanceV2(t *testing.T) { runAcceptance(t, true) }

func runAcceptance(t *testing.T, v2 bool) {
	host, port := test.RedisAddr(t)
	conn := test.RedisConn(t)

	sourceConf := map[string]string{
		config.KeyHost:          host,
		config.KeyPort:          port,
		config.KeyMode:          string(config.ModeStream),
		config.KeyPollingPeriod: (10 * time.Millisecond).String(),
	}
	destConf := map[string]string{
		config.KeyHost: host,
		config.KeyPort: port,
		config.KeyMode: string(config.ModeStream),
	}

	driver := AcceptanceTestDriver{
		ConfigurableAcceptanceTestDriver: sdk.ConfigurableAcceptanceTestDriver{
			Config: sdk.ConfigurableAcceptanceTestDriverConfig{
				Connector:         Connector,
				SourceConfig:      sourceConf,
				DestinationConfig: destConf,
				ReadAllFromSource: true,
				Capabilities: sdk.AcceptanceCapabilities{
					Destination: sdk.DestinationCapabilities{Idempotence: sdk.IdempotenceNo},
				},
				GoleakOptions: []goleak.Option{goleak.IgnoreCurrent()},
			},
		},
		rand: rand.New(rand.NewSource(time.Now().UnixNano())), //nolint:gosec // only used for testing purpose
	}
	// Every test gets its own stream, so a test never reads what an earlier
	// one wrote and the suite can share one server.
	driver.Config.BeforeTest = func(t *testing.T) {
		key := test.UniqueKey(t)
		sourceConf[config.KeyRedisKey] = key
		destConf[config.KeyRedisKey] = key
		_, err := conn.Do("DEL", key)
		if err != nil {
			t.Fatalf("DEL %s: %v", key, err)
		}
	}
	driver.Config.AfterTest = func(*testing.T) {
		_, _ = conn.Do("DEL", sourceConf[config.KeyRedisKey])
	}

	if v2 {
		sdk.AcceptanceTestV2(t, driver)

		return
	}

	sdk.AcceptanceTest(t, driver)
}

type AcceptanceTestDriver struct {
	rand *rand.Rand
	sdk.ConfigurableAcceptanceTestDriver
}

var positionCounter atomic.Int64

// GenerateLargeRecord generates a record whose payload field value is size bytes long.
func (d AcceptanceTestDriver) GenerateLargeRecord(t *testing.T, op opencdc.Operation, size int) opencdc.Record {
	t.Helper()

	r := d.GenerateRecord(t, op)
	r.Payload.After = opencdc.RawData(fmt.Sprintf(`{"%s":"%s"}`, d.randString(32), strings.Repeat("x", size)))

	return r
}

// GenerateRecord overrides the pre-defined generate record function to generate the records in required format.
func (d AcceptanceTestDriver) GenerateRecord(*testing.T, opencdc.Operation) opencdc.Record {
	key := d.Config.SourceConfig[config.KeyRedisKey]
	return opencdc.Record{
		Position:  opencdc.Position(fmt.Sprintf("pos-%d", positionCounter.Add(1))),
		Operation: opencdc.OperationCreate,
		Metadata:  opencdc.Metadata{"key": key},
		Key:       opencdc.RawData(key),
		Payload: opencdc.Change{After: opencdc.RawData(
			fmt.Sprintf(`{"%s":"%s"}`, d.randString(32), d.randString(32)),
		)},
	}
}

// randString generates a random string of length n.
// (source: https://stackoverflow.com/a/31832326)
func (d AcceptanceTestDriver) randString(n int) string {
	const letterBytes = `0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz`
	const (
		letterIdxBits = 6                    // 6 bits to represent a letter index
		letterIdxMask = 1<<letterIdxBits - 1 // All 1-bits, as many as letterIdxBits
		letterIdxMax  = 63 / letterIdxBits   // # of letter indices fitting in 63 bits
	)
	sb := strings.Builder{}
	sb.Grow(n)
	// src.Int63() generates 63 random bits, enough for letterIdxMax characters
	for i, cache, remain := n-1, d.rand.Int63(), letterIdxMax; i >= 0; {
		if remain == 0 {
			cache, remain = d.rand.Int63(), letterIdxMax
		}
		if idx := int(cache & letterIdxMask); idx < len(letterBytes) {
			sb.WriteByte(letterBytes[idx])
			i--
		}
		cache >>= letterIdxBits
		remain--
	}
	return sb.String()
}
