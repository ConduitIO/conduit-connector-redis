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

package iterator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/gomodule/redigo/redis"
	"gopkg.in/tomb.v2"
)

type PubSubIterator struct {
	key     string
	psc     *redis.PubSubConn
	records []opencdc.Record
	mux     *sync.Mutex
	tomb    *tomb.Tomb
	// notify is signalled (without blocking) after a message is queued, so a
	// waiting Next wakes up.
	notify chan struct{}
}

// NewPubSubIterator creates a new instance of redis pubsub iterator and starts listening for new messages on channel
func NewPubSubIterator(ctx context.Context, client redis.Conn, key string) (*PubSubIterator, error) {
	psc := &redis.PubSubConn{Conn: client}
	tmbWithCtx, _ := tomb.WithContext(ctx)
	cdc := &PubSubIterator{
		key:     key,
		psc:     psc,
		mux:     &sync.Mutex{},
		tomb:    tmbWithCtx,
		records: make([]opencdc.Record, 0),
		notify:  make(chan struct{}, 1),
	}

	// subscribe to all the channels matching the passed pattern
	if err := psc.Subscribe(key); err != nil {
		return nil, err
	}

	cdc.tomb.Go(cdc.startListener(ctx))

	return cdc, nil
}

// Next blocks until a message is queued, the listener fails or ctx is
// cancelled, and returns the oldest queued message.
func (i *PubSubIterator) Next(ctx context.Context) (opencdc.Record, error) {
	for {
		if rec, ok := i.pop(); ok {
			return rec, nil
		}
		select {
		case <-i.notify:
		case <-i.tomb.Dying():
			// return what was queued before the listener stopped first
			if rec, ok := i.pop(); ok {
				return rec, nil
			}
			return opencdc.Record{}, i.tomb.Err()
		case <-ctx.Done():
			return opencdc.Record{}, ctx.Err()
		}
	}
}

func (i *PubSubIterator) pop() (opencdc.Record, bool) {
	i.mux.Lock()
	defer i.mux.Unlock()
	if len(i.records) == 0 {
		return opencdc.Record{}, false
	}
	rec := i.records[0]
	i.records = i.records[1:]
	return rec, true
}

// Stop stops the listener and waits for it to return. Receive blocks until
// the server sends something, so Stop unsubscribes: the server's reply wakes
// the listener, which then sees the tomb dying and closes the connection.
func (i *PubSubIterator) Stop() error {
	i.tomb.Kill(errors.New("listener stopped"))
	select {
	case <-i.tomb.Dead():
		// the listener already returned (connection error)
		return nil
	default:
	}
	if err := i.psc.Unsubscribe(); err != nil {
		// The connection is broken, so Receive returns an error and the
		// listener stops on its own; close it to make sure.
		_ = i.psc.Close()
	}
	<-i.tomb.Dead()
	return nil
}

// startListener is the go routine function listening for new messages on provided channel in an infinite loop
func (i *PubSubIterator) startListener(ctx context.Context) func() error {
	return func() error {
		for {
			select {
			case <-i.tomb.Dying():
				if err := i.psc.Close(); err != nil {
					return fmt.Errorf("error closing the pubsub connection: %w", err)
				}
				return fmt.Errorf("tomb error: %w", i.tomb.Err())
			default:
				switch n := i.psc.Receive().(type) {
				case redis.Message:
					metadata := opencdc.Metadata{
						"type":    "message",
						"channel": n.Channel,
					}
					metadata.SetCreatedAt(time.Now())

					// acquire lock before appending the new records to records slice, to avoid race between Next() and append
					i.mux.Lock()
					i.records = append(i.records, sdk.Util.Source.NewRecordCreate(
						[]byte(fmt.Sprintf("%s_%d", n.Channel, time.Now().UnixNano())),
						metadata,
						opencdc.RawData(n.Channel),
						opencdc.RawData(n.Data),
					))
					i.mux.Unlock()
					select {
					case i.notify <- struct{}{}:
					default:
					}
				case redis.Subscription:
					// this message is only received at time of successful subscription/unsubscription
					sdk.Logger(i.tomb.Context(ctx)).Trace().
						Str("kind", n.Kind).
						Int("sub_count", n.Count).
						Str("channel", n.Channel).
						Msg("new subscription message received")
				case redis.Pong:
					sdk.Logger(i.tomb.Context(ctx)).Trace().
						Msg("pong message received")
				case error:
					return n
				default:
					// There can only be 4 type of messages, if in future a new message type is added log unknown type error
					// So we can rectify it ASAP, instead of it being buried in lower level logs
					sdk.Logger(ctx).Error().Str("msg_type", fmt.Sprintf("%T", n)).Msg("unknown message type received")
					// skip returning error, so as not to break existing functionality
				}
			}
		}
	}
}
