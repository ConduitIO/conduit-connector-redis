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

// ValueUnsupported: a record's payload cannot be written to the stream
// without changing it: a value is an object, an array or null (without
// stream.writeNestedAsJSON), a field name appears twice, or the payload is
// not valid UTF-8 (or has an escape that is not valid Unicode).
const ValueUnsupported = "REDIS_VALUE_UNSUPPORTED"

// AOFOff: the destination cannot confirm that a batch reached disk. The
// server has no append-only file (appendonly no), does not support WAITAOF
// (Redis before 7.2), or did not sync the batch within stream.syncTimeout.
// Redis acknowledges XADD from memory, so a crash then loses entries the
// destination had already acknowledged to Conduit.
const AOFOff = "REDIS_AOF_OFF"

// AOFNotSynced: the batch was written but WAITAOF did not report it synced to
// the append-only file within stream.syncTimeout. Nothing in the batch is
// acknowledged; Conduit redelivers it and the stream may hold the entries
// twice.
const AOFNotSynced = "REDIS_AOF_NOT_SYNCED"

// DestinationReplica: the destination was opened on a replica. A replica
// refuses writes (READONLY), and one promoted later would accept entries
// the old primary never saw.
const DestinationReplica = "REDIS_DESTINATION_IS_REPLICA"
