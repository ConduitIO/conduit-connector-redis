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

package codes

const (
	// StreamGap: entries the source had not read yet were removed from the
	// stream (trimmed by XTRIM or XADD MAXLEN/MINID, deleted by XDEL, or
	// evicted with the rest of the stream) before the source read them.
	StreamGap = "REDIS_STREAM_GAP"
	// StreamGapUnverifiable: the entry at the saved position is no longer in
	// the stream, and the source cannot tell whether entries after it were
	// removed with it. This happens when the stream was trimmed past the
	// position while the source was stopped or before it caught up after a
	// restart, and on Redis before 7.0, which does not report entries-added.
	StreamGapUnverifiable = "REDIS_STREAM_GAP_UNVERIFIABLE"
	// PositionInvalid: the saved position is not a stream entry ID.
	PositionInvalid = "REDIS_POSITION_INVALID"
)
