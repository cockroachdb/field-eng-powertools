// Copyright 2026 The Cockroach Authors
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
//
// SPDX-License-Identifier: Apache-2.0

// Package changefeed reads CockroachDB tables through a sinkless
// changefeed, so that a process can learn of other processes' writes as
// they commit instead of polling.
//
// # Core
//
// A [Feed] runs one CREATE CHANGEFEED statement, with no sink, over one
// or more tables or column families, on a connection it dials for that
// feed alone. Each feed starts at a cursor read from
// cluster_logical_timestamp() just before, so it delivers every change
// committed after the cursor and nothing older: there is no initial
// scan. Each row is decoded into a [Row]: the table, the primary key,
// the row after the change, and its MVCC timestamp, or a resolved
// timestamp.
//
// The feed asks for a resolved timestamp every [Config.Resolved] and
// uses them as a heartbeat: a feed that delivers no row of any kind for
// [Config.Liveness] is restarted, as is a feed that fails. Every
// restart starts at a fresh cursor, after a backoff, and calls each
// [Handler.CatchUp] with that cursor before delivering the new feed's
// rows, so that consumers re-read what the gap may have missed.
// Restarting from the last resolved timestamp instead would make the
// cluster re-send several seconds of every change to the targets.
//
// Errors that a restart cannot fix, such as disabled rangefeeds, a
// missing SELECT privilege or an unknown table, stop the feed instead;
// [Classify] tells them apart, and [Feed.Run] returns them as a
// [*PermanentError]. A consumer then falls back to polling.
// [Feed.Health] and [Feed.State] report what the feed is doing.
//
// One process should run one Feed and share it: [Feed.Subscribe]
// accepts any number of handlers, so the feed fans out to consumers in
// memory. The feed calls handlers one at a time, never concurrently,
// and they must not block: a handler that blocks holds up the feed and
// every other handler, and the feed becomes lagged. An error from any
// handler's CatchUp restarts the feed for all of them.
//
// # Wake-ups
//
// [Wakeups] maps the feed's rows, filtered by a predicate, to debounced
// notify-style wake-ups for consumers that wait for a table to change:
// a [Waker] closes a channel instead of sending, so it never blocks the
// feed. A Waker also reports whether the feed is live; when it is not,
// and for good once the feed has stopped, consumers poll instead.
//
// # Row delivery
//
// A consumer that needs the rows themselves, such as a tailer that
// keeps its own ordering and gap filling, subscribes a [Handler]
// directly and receives every row, resolved timestamps included.
//
// # Requirements
//
// Sinkless changefeeds need the cluster setting kv.rangefeed.enabled,
// which is off on a new self-hosted cluster, and the SELECT privilege on
// every target table. They need neither the CHANGEFEED privilege nor an
// enterprise license. A target table with more than one column family
// must be targeted one family at a time ([Target.Family]); adding a
// family to a watched single-family table stops the feed.
//
// The feed delivers every change to its targets in the whole cluster,
// whether or not a consumer is interested, so it suits tables whose
// write rate is moderate. Deletes reach the feed too, unless they are
// made in a session with disable_changefeed_replication set, or by a
// row-level TTL job on a table with ttl_disable_changefeed_replication.
//
// See README.md in this directory for how to move polling consumers
// onto this package.
package changefeed
