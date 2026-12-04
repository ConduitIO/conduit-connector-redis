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
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/gomodule/redigo/redis"
	"github.com/rafaeljusto/redigomock"
	"github.com/stretchr/testify/assert"
	"gopkg.in/tomb.v2"
)

func TestStop(t *testing.T) {
	tb := &tomb.Tomb{}
	tb.Go(func() error { <-tb.Dying(); return nil })
	tb.Kill(nil)
	<-tb.Dead() // the listener already returned
	cdc := PubSubIterator{tomb: tb}
	err := cdc.Stop()
	assert.Nil(t, err)
}

func TestNext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	tmbWithCtx, ctx := tomb.WithContext(ctx)
	cdc := PubSubIterator{tomb: tmbWithCtx, mux: &sync.Mutex{}, notify: make(chan struct{}, 1)}
	dummyRec := opencdc.Record{Payload: opencdc.Change{After: opencdc.RawData("dummy_payload")}}
	cdc.records = append(cdc.records, dummyRec)
	res, err := cdc.Next(ctx)
	assert.Nil(t, err)
	assert.Equal(t, res, dummyRec)

	// Next blocks while nothing is queued and returns when ctx is cancelled.
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	res, err = cdc.Next(ctx)
	assert.Equal(t, opencdc.Record{}, res)
	assert.EqualError(t, err, "context canceled")
}

func TestNewCDCIterator(t *testing.T) {
	redisChannel := "subchannel"
	conn := redigomock.NewConn()
	response := PubSubIterator{
		key:     redisChannel,
		psc:     &redis.PubSubConn{Conn: conn},
		records: []opencdc.Record{},
		mux:     &sync.Mutex{},
	}

	conn.Command("SUBSCRIBE", redisChannel).Expect([]interface{}{
		[]byte("subscribe"),
		[]byte(redisChannel),
		[]byte("1"),
	})
	messages := [][]byte{
		[]byte("value1"),
		[]byte("value2"),
		[]byte("value3"),
		[]byte("finished"),
	}
	for _, message := range messages {
		conn.AddSubscriptionMessage([]interface{}{
			[]byte("message"),
			[]byte(redisChannel),
			message,
		})
	}
	res, err := NewPubSubIterator(context.Background(), conn, redisChannel)
	assert.Nil(t, err)
	assert.NotNil(t, res)
	assert.Equal(t, response.key, res.key)
	assert.Equal(t, response.psc, res.psc)
}

func TestNewCDCIterator_Next(t *testing.T) {
	redisChannel := "subchannel"
	testMessage := "some_dummy_message"
	testMessage1 := "some_dummy_message1"
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	conn, err := redis.Dial("tcp", mr.Addr())
	if err != nil {
		t.Fatal(err)
	}
	response := PubSubIterator{
		key:     redisChannel,
		psc:     &redis.PubSubConn{Conn: conn},
		records: []opencdc.Record{},
		mux:     &sync.Mutex{},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res, err := NewPubSubIterator(ctx, conn, redisChannel)
	assert.Nil(t, err)
	assert.NotNil(t, res)
	assert.Equal(t, response.key, res.key)
	assert.Equal(t, response.psc, res.psc)
	// publish is a fire and forget method, give a few ms for goroutines to start
	// otherwise messages might be lost and tests will fail
	time.Sleep(10 * time.Millisecond)
	mr.Publish(redisChannel, testMessage)
	mr.Publish(redisChannel, testMessage1)

	rec, err := res.Next(ctx)
	assert.NoError(t, err)
	assert.Equal(t, testMessage, string(rec.Payload.After.Bytes()))
	rec, err = res.Next(ctx)
	assert.NoError(t, err)
	assert.Equal(t, testMessage1, string(rec.Payload.After.Bytes()))

	// no more messages: Next blocks until ctx is cancelled
	cancel()
	rec, err = res.Next(ctx)
	assert.Empty(t, rec)
	assert.EqualError(t, err, "context canceled")
	assert.NoError(t, res.Stop())
}
