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
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/destination"
	"github.com/conduitio-labs/conduit-connector-redis/test"
)

// The destination batches by default: with no batching every record is its own
// WAITAOF, which under appendfsync everysec acknowledges about one record a
// second (benchmarks/redis-destination: 1.0 rec/s against 9842 rec/s at a batch
// size of 10000). The defaults are what the specification says, and what the
// destination uses when the pipeline sets nothing.
func TestDestinationBatch_Defaults(t *testing.T) {
	ctx := context.Background()
	dst := Connector.NewDestination()

	cfg := map[string]string{config.KeyRedisKey: "k", config.KeyMode: string(config.ModeStream)}
	if err := test.ConfigureDestination(ctx, dst, cfg); err != nil {
		t.Fatal(err)
	}

	got, ok := dst.Config().(*destination.Config)
	if !ok {
		t.Fatalf("destination config is %T", dst.Config())
	}

	if got.BatchSize != destination.DefaultBatchSize || got.BatchDelay != destination.DefaultBatchDelay {
		t.Fatalf("batch defaults %d / %v, want %d / %v", got.BatchSize, got.BatchDelay,
			destination.DefaultBatchSize, destination.DefaultBatchDelay)
	}

	// The specification (connector.yaml) documents the same values.
	spec, err := test.Specification()
	if err != nil {
		t.Fatal(err)
	}

	if p := spec.DestinationParams["sdk.batch.size"]; p.Default != "10000" {
		t.Errorf("connector.yaml sdk.batch.size default %q, want 10000", p.Default)
	}

	if p := spec.DestinationParams["sdk.batch.delay"]; p.Default != (100 * time.Millisecond).String() {
		t.Errorf("connector.yaml sdk.batch.delay default %q, want 100ms", p.Default)
	}

	// An explicit 0 still turns batching off.
	cfg["sdk.batch.size"] = "0"
	off := Connector.NewDestination()

	if err := test.ConfigureDestination(ctx, off, cfg); err != nil {
		t.Fatal(err)
	}

	if size := off.Config().(*destination.Config).BatchSize; size != 0 { //nolint:forcetypeassert // type checked above
		t.Errorf("explicit sdk.batch.size 0 gave %d", size)
	}
}
