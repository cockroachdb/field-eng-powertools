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

package changefeed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Defaults, measured on CockroachDB v26.4 with resolved and
// min_checkpoint_frequency at one second: resolved rows arrived every
// one to three seconds (every three on an idle table, and at worst
// every 5.8 seconds across a lease failover), and a healthy feed's
// resolved timestamp never trailed the clock by more than about six
// seconds.
const (
	defaultResolved       = time.Second
	defaultLiveness       = 10 * time.Second
	defaultResolvedLag    = 10 * time.Second
	defaultStartup        = time.Second
	defaultBackoffInitial = 500 * time.Millisecond
	defaultBackoffMax     = 10 * time.Second
	maxBackoff            = time.Hour
	// closeTimeout bounds closing a feed's connection.
	closeTimeout = 5 * time.Second
)

// A Target is a table, or one column family of a table, that a feed
// watches.
type Target struct {
	// Table is the table's SQL name, optionally qualified with its
	// database and schema. A [fmt.Stringer] is used instead of a plain
	// string so that implementations can provide proper SQL identifier
	// quoting and sanitization.
	Table fmt.Stringer
	// Family, if not nil, names one column family of the table to
	// watch, as in FOR TABLE t FAMILY f. A table with more than one
	// column family must be targeted this way. The feed then names the
	// target's rows "<table>.<family>" (see [Row.Table]), and a change
	// that touches only other families produces no row.
	Family fmt.Stringer
}

// Config is passed to [New]. Every duration left at zero takes its
// default.
type Config struct {
	// ConnConfig describes how to connect. Each feed start dials a new
	// connection from a copy of it and closes that connection when the
	// feed ends: a sinkless changefeed can only be stopped by closing
	// its connection, so the connection must never return to a pool.
	// For a pool, pass pool.Config().ConnConfig. The feed clears any
	// statement_timeout on its connection, since its statement never
	// ends.
	ConnConfig *pgx.ConnConfig
	// Dial, if set, opens each feed's connection instead of
	// [pgx.ConnectConfig].
	Dial func(ctx context.Context, config *pgx.ConnConfig) (*pgx.Conn, error)
	// Targets are the tables, or column families, to watch. At least
	// one is required.
	Targets []Target

	// Resolved is how often the feed asks for a resolved timestamp, as
	// both the resolved and min_checkpoint_frequency options. Resolved
	// rows are the feed's heartbeat. Default one second.
	Resolved time.Duration
	// Liveness restarts a feed that delivers no row of any kind, change
	// or resolved timestamp, for this long. It also bounds dialing and
	// reading the cursor. It must exceed Resolved, and should exceed
	// the cluster's resolved lag (four to seven seconds at default
	// cluster settings), because the first resolved row arrives only
	// that long after a feed starts. Default ten seconds.
	Liveness time.Duration
	// ResolvedLag marks a running feed [StateLagged] while its last
	// resolved timestamp trails the local clock by more than this:
	// changes are then being delivered late, typically during a node
	// drain, a range event or overload, and consumers that need low
	// latency should read the table instead. Resolved timestamps always
	// trail the clock by the cluster's closed timestamp target duration
	// (kv.closed_timestamp.target_duration, three seconds by default),
	// and by up to Resolved more just before each one arrives, so
	// ResolvedLag must exceed Resolved and should exceed it by more than
	// that. Default ten seconds.
	ResolvedLag time.Duration
	// Startup is how long a new feed must run without an error, if it
	// has delivered no row, before it counts as running. Errors such as
	// a missing privilege or disabled rangefeeds arrive within
	// milliseconds. Default one second.
	Startup time.Duration
	// BackoffInitial and BackoffMax set the delay between restarts,
	// which doubles from BackoffInitial up to BackoffMax. Jitter makes
	// each delay up to a quarter shorter or longer than that. The delay
	// starts over once a feed has delivered a resolved timestamp.
	// Defaults half a second and ten seconds.
	BackoffInitial time.Duration
	BackoffMax     time.Duration

	// Logger receives the feed's log messages. Nil uses
	// [slog.Default].
	Logger *slog.Logger

	// Test seams. filter drops rows for which it returns false before
	// they count for liveness or are delivered. now replaces
	// time.Now for the lag check. skipRangefeedCheck leaves the
	// rangefeed check to the statement.
	filter             func(Row) bool
	now                func() time.Time
	skipRangefeedCheck bool
}

// sanitize checks for mis-configuration and applies defaults.
func (c *Config) sanitize() error {
	if c.ConnConfig == nil {
		return errors.New("connection config must be set")
	}
	if len(c.Targets) == 0 {
		return errors.New("at least one target is required")
	}
	for i, target := range c.Targets {
		if target.Table == nil || target.Table.String() == "" {
			return fmt.Errorf("target %d: table must be set", i)
		}
		if target.Family != nil && target.Family.String() == "" {
			return fmt.Errorf("target %d: family must be nil or non-empty", i)
		}
	}
	setDefault(&c.Resolved, defaultResolved)
	setDefault(&c.Liveness, defaultLiveness)
	setDefault(&c.ResolvedLag, defaultResolvedLag)
	setDefault(&c.Startup, defaultStartup)
	setDefault(&c.BackoffInitial, defaultBackoffInitial)
	setDefault(&c.BackoffMax, defaultBackoffMax)
	switch {
	case c.Resolved < time.Millisecond:
		return errors.New("resolved interval must be at least one millisecond")
	case c.Liveness <= c.Resolved:
		return errors.New("liveness must exceed the resolved interval")
	case c.ResolvedLag <= c.Resolved:
		return errors.New("resolved lag must exceed the resolved interval")
	case c.BackoffInitial < time.Millisecond:
		return errors.New("initial backoff must be at least one millisecond")
	case c.BackoffMax < c.BackoffInitial:
		return errors.New("maximum backoff must not be less than the initial backoff")
	case c.BackoffMax > maxBackoff:
		return fmt.Errorf("maximum backoff must not exceed %s", maxBackoff)
	}
	if c.Dial == nil {
		c.Dial = pgx.ConnectConfig
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.now == nil {
		c.now = time.Now
	}
	return nil
}

func setDefault(value *time.Duration, fallback time.Duration) {
	if *value <= 0 {
		*value = fallback
	}
}

// statement returns the CREATE CHANGEFEED statement, which takes the
// cursor as its only parameter. The options are those the feed's
// behavior depends on:
//   - updated, so every change carries its MVCC timestamp;
//   - cursor, so the feed starts at a known timestamp instead of
//     replaying every table with an initial scan;
//   - resolved with an equal min_checkpoint_frequency, without which a
//     sinkless feed emits resolved rows only every 30 seconds;
//   - schema_change_policy = 'nobackfill', so a schema change that
//     rewrites a table does not replay it into every feed.
//
// The format (JSON) and envelope (wrapped) are the defaults.
func (c *Config) statement() string {
	var sb strings.Builder
	sb.WriteString("CREATE CHANGEFEED FOR TABLE ")
	for i, target := range c.Targets {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(target.Table.String())
		if target.Family != nil {
			sb.WriteString(" FAMILY ")
			sb.WriteString(target.Family.String())
		}
	}
	interval := fmt.Sprintf("'%dms'", c.Resolved.Milliseconds())
	fmt.Fprintf(&sb, " WITH updated, cursor = $1, resolved = %[1]s, "+
		"min_checkpoint_frequency = %[1]s, schema_change_policy = 'nobackfill'", interval)
	return sb.String()
}
