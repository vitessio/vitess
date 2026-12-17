/*
Copyright 2026 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package maintained

// Reason says why an instance is not serving. Reasons are a fixed set, so they
// are safe to use as metric labels and to log: they never carry query text or
// values.
type Reason string

const (
	// ReasonNone means the instance is serving.
	ReasonNone Reason = ""
	// ReasonSeeding means the first seed hasn't finished.
	ReasonSeeding Reason = "seeding"
	// ReasonCopying means a chunked seed is in progress: the value covers
	// only the chunks read so far.
	ReasonCopying Reason = "copying"
	// ReasonCopy means a chunked seed couldn't go on: a row change moved a
	// row between chunks with a row image that can't be split, or two
	// chunks' values couldn't be merged.
	ReasonCopy Reason = "copy"
	// ReasonSeedFailed means the last seed failed.
	ReasonSeedFailed Reason = "seed_failed"
	// ReasonTableMissing means the table doesn't exist. The engine keeps
	// looking for it, with a backoff of at most 30s, but counts and logs
	// only the first look as a failed seed.
	ReasonTableMissing Reason = "table_missing"
	// ReasonUnsupported means the table, its data or the instance's settings
	// don't allow a value, as a seed reported with UnsupportedError: a
	// column type the maintainer can't read, say, or more buckets than it
	// keeps. Retrying won't help until one of them changes, so the engine
	// retries only every Config.MaxReseedDelay, without counting or logging
	// each retry as a failed seed.
	ReasonUnsupported Reason = "unsupported"
	// ReasonDDL means a DDL changed the table or a column the instance reads.
	ReasonDDL Reason = "ddl"
	// ReasonUnparseableDDL means a DDL on a watched table couldn't be parsed.
	ReasonUnparseableDDL Reason = "unparseable_ddl"
	// ReasonTableDropped means the table was dropped or renamed away.
	ReasonTableDropped Reason = "table_dropped"
	// ReasonJournal means a VReplication journal moved the table's traffic.
	ReasonJournal Reason = "journal"
	// ReasonBind means the value can't be kept for the table's columns.
	ReasonBind Reason = "bind"
	// ReasonRow means the value couldn't apply a row change.
	ReasonRow Reason = "row"
	// ReasonRowImage means a row change lacked column values the value
	// needs, as under binlog_row_image=MINIMAL. See RowImageError.
	ReasonRowImage Reason = "row_image"
	// ReasonNoFields means a row change arrived before the table's columns.
	ReasonNoFields Reason = "no_fields"
	// ReasonProtocol means the stream's events were out of the expected order.
	ReasonProtocol Reason = "protocol"
	// ReasonPositionGap means the instance's position can't be continued by
	// the stream, so its value may have missed transactions.
	ReasonPositionGap Reason = "position_gap"
	// ReasonStreamError means the stream failed in a way that may have lost
	// events.
	ReasonStreamError Reason = "stream_error"
	// ReasonBinlogsPurged means the server no longer has the binary logs the
	// stream needed to continue from the instance's position.
	ReasonBinlogsPurged Reason = "binlogs_purged"
	// ReasonRemoved means the instance was removed.
	ReasonRemoved Reason = "removed"
	// ReasonClosed means the engine closed.
	ReasonClosed Reason = "closed"
)
