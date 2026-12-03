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

package iterator

import (
	"testing"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/stretchr/testify/assert"
)

func id(s string) streamID {
	v, err := parseStreamID(s)
	if err != nil {
		panic(err)
	}
	return v
}

func TestParseStreamID(t *testing.T) {
	assert.Equal(t, streamID{ms: 1652107432000, seq: 3}, id("1652107432000-3"))
	for _, bad := range []string{"", "5", "a-1", "1-b", "-1", "1-", "channel_123"} {
		_, err := parseStreamID(bad)
		assert.Error(t, err, bad)
	}
	assert.True(t, id("1-9").less(id("2-0")))
	assert.True(t, id("2-0").less(id("2-1")))
	assert.False(t, id("2-1").less(id("2-1")))
}

// Redis before 7.0 reports neither entries-added nor max-deleted-entry-id.
func TestCheckContinuity_NoCounters(t *testing.T) {
	i := &StreamIterator{key: "k", lastID: "5-0"}
	err := i.checkContinuity(streamInfo{
		exists: true, length: 3, hasFirst: true, firstID: id("1-0"),
		lastGeneratedID: id("7-0"), hasPositionEntry: true,
	})
	assert.Equal(t, codes.StreamGapUnverifiable, codes.Of(err))

	// nothing read yet: nothing to verify
	i.lastID = startID
	assert.NoError(t, i.checkContinuity(streamInfo{exists: true, length: 3}))
}

func TestCheckContinuity(t *testing.T) {
	base := streamInfo{exists: true, counters: true, hasFirst: true, lastGeneratedID: id("10-0"), hasPositionEntry: true}
	tests := []struct {
		name       string
		lastID     string
		added      int64
		addedKnown bool
		info       func(streamInfo) streamInfo
		want       string
	}{{
		name: "position entry present", lastID: "5-0",
		info: func(s streamInfo) streamInfo { s.firstID, s.length, s.entriesAdded = id("3-0"), 8, 10; return s },
	}, {
		name: "unread entry deleted", lastID: "5-0", added: 5, addedKnown: true,
		info: func(s streamInfo) streamInfo {
			s.firstID, s.length, s.entriesAdded, s.maxDeletedID = id("1-0"), 9, 10, id("7-0")
			return s
		},
		want: codes.StreamGap,
	}, {
		name: "read entry deleted", lastID: "5-0",
		info: func(s streamInfo) streamInfo {
			s.firstID, s.length, s.entriesAdded, s.maxDeletedID = id("1-0"), 9, 10, id("5-0")
			return s
		},
	}, {
		name: "position trimmed, count unknown", lastID: "5-0",
		info: func(s streamInfo) streamInfo {
			s.firstID, s.length, s.entriesAdded, s.lastGeneratedID = id("6-0"), 5, 10, id("10-0")
			return s
		},
		want: codes.StreamGapUnverifiable,
	}, {
		name: "trimmed to empty, nothing added after the position", lastID: "5-0",
		info: func(s streamInfo) streamInfo {
			s.hasFirst, s.length, s.entriesAdded, s.lastGeneratedID = false, 0, 5, id("5-0")
			return s
		},
	}, {
		name: "trimmed to empty, entries added after the position, count unknown", lastID: "5-0",
		info: func(s streamInfo) streamInfo {
			s.hasFirst, s.length, s.entriesAdded, s.lastGeneratedID = false, 0, 7, id("7-0")
			return s
		},
		want: codes.StreamGapUnverifiable,
	}, {
		name: "position trimmed, only read entries removed", lastID: "5-0", added: 5, addedKnown: true,
		info: func(s streamInfo) streamInfo {
			s.firstID, s.length, s.entriesAdded, s.lastGeneratedID = id("6-0"), 5, 10, id("10-0")
			return s
		},
	}, {
		name: "position trimmed, unread entries removed", lastID: "5-0", added: 5, addedKnown: true,
		info: func(s streamInfo) streamInfo {
			s.firstID, s.length, s.entriesAdded, s.lastGeneratedID = id("8-0"), 3, 10, id("10-0")
			return s
		},
		want: codes.StreamGap,
	}, {
		name: "stream emptied after everything was read", lastID: "5-0", added: 5, addedKnown: true,
		info: func(s streamInfo) streamInfo { s.hasFirst, s.length, s.entriesAdded = false, 0, 5; return s },
	}, {
		name: "stream emptied with unread entries", lastID: "5-0", added: 5, addedKnown: true,
		info: func(s streamInfo) streamInfo {
			s.hasFirst, s.length, s.entriesAdded, s.lastGeneratedID = false, 0, 7, id("7-0")
			return s
		},
		want: codes.StreamGap,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			i := &StreamIterator{key: "k", lastID: tt.lastID, added: tt.added, addedKnown: tt.addedKnown}
			err := i.checkContinuity(tt.info(base))
			if tt.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.Equal(t, tt.want, codes.Of(err), "err: %v", err)
		})
	}
}

func TestTrack(t *testing.T) {
	recs := func(ids ...string) []opencdc.Record {
		out := make([]opencdc.Record, 0, len(ids))
		for _, s := range ids {
			out = append(out, opencdc.Record{Position: opencdc.Position(s)})
		}
		return out
	}
	info := streamInfo{exists: true, counters: true, hasFirst: true, firstID: id("4-0"), length: 7, entriesAdded: 10}

	// read to the end: the count is entries-added
	i := &StreamIterator{recordsPerCall: 10}
	i.track(info, recs("4-0", "5-0"))
	assert.True(t, i.addedKnown)
	assert.Equal(t, int64(10), i.added)

	// full batch from the oldest entry, nothing deleted after it: 3 entries
	// were removed before 4-0, so 4-0 and 5-0 are entries 4 and 5
	i = &StreamIterator{recordsPerCall: 2}
	i.track(info, recs("4-0", "5-0"))
	assert.True(t, i.addedKnown)
	assert.Equal(t, int64(5), i.added)

	// full batch not from the oldest entry with an unknown count stays unknown
	i = &StreamIterator{recordsPerCall: 2}
	i.track(info, recs("6-0", "7-0"))
	assert.False(t, i.addedKnown)

	// a known count advances by the batch
	i = &StreamIterator{recordsPerCall: 2, added: 5, addedKnown: true}
	i.track(info, recs("6-0", "7-0"))
	assert.Equal(t, int64(7), i.added)

	// no counters (Redis before 7.0): unknown
	i = &StreamIterator{recordsPerCall: 10, added: 5, addedKnown: true}
	i.track(streamInfo{exists: true}, recs("6-0"))
	assert.False(t, i.addedKnown)
}

func TestCheckSameStream(t *testing.T) {
	base := streamInfo{
		exists: true, counters: true, hasFirst: true, firstID: id("1-0"), length: 10,
		entriesAdded: 10, lastGeneratedID: id("10-0"), hasPositionEntry: true,
	}
	tests := []struct {
		name       string
		added      int64
		addedKnown bool
		info       func(streamInfo) streamInfo
		want       string
	}{{
		name: "same stream",
		info: func(s streamInfo) streamInfo { return s },
	}, {
		name: "key missing",
		info: func(streamInfo) streamInfo { return streamInfo{} },
		want: codes.StreamMissing,
	}, {
		name: "rewound: last generated ID before the position",
		info: func(s streamInfo) streamInfo { s.lastGeneratedID, s.hasPositionEntry = id("3-0"), false; return s },
		want: codes.StreamReset,
	}, {
		name: "entries-added went down", added: 10, addedKnown: true,
		info: func(s streamInfo) streamInfo { s.entriesAdded, s.length = 4, 4; return s },
		want: codes.StreamReset,
	}, {
		name: "position entry replaced",
		info: func(s streamInfo) streamInfo { s.hasPositionEntry = false; return s },
		want: codes.StreamReset,
	}, {
		name: "position entry deleted with XDEL",
		info: func(s streamInfo) streamInfo { s.hasPositionEntry, s.maxDeletedID = false, id("5-0"); return s },
	}, {
		name: "position entry trimmed",
		info: func(s streamInfo) streamInfo { s.hasPositionEntry, s.firstID = false, id("6-0"); return s },
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			i := &StreamIterator{key: "k", lastID: "5-0", added: tt.added, addedKnown: tt.addedKnown}
			err := i.checkSameStream(id("5-0"), tt.info(base))
			if tt.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.Equal(t, tt.want, codes.Of(err), "err: %v", err)
		})
	}
}
