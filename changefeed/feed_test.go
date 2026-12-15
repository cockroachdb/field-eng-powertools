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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/field-eng-powertools/hlc"
	"github.com/cockroachdb/field-eng-powertools/stopper"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFeedCursorAndCatchUp checks that a feed starts at its cursor, with
// no initial scan, that CatchUp gets that cursor, and that after a
// restart every write is covered by either the new feed or a read as of
// its cursor.
func TestFeedCursorAndCatchUp(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.t (k INT PRIMARY KEY, v STRING)")
	f.exec(t, "INSERT INTO {db}.t VALUES (1, 'before')")

	var rec recorder
	var sess sessions
	cfg := f.config(Target{Table: f.table("t")})
	cfg.Dial = sess.dial
	feed := start(t, cfg, rec.handler())
	feed.requireStarted(t)

	cursors := rec.cursors()
	require.Len(t, cursors, 1)
	first := cursors[0]
	assert.Equal(t, first, feed.Health().Cursor)
	// The row written before the cursor is the catch-up's to read.
	assert.Equal(t, 1, f.count(t, "SELECT count(*) FROM {db}.t AS OF SYSTEM TIME '"+
		first.String()+"' WHERE k = 1"))

	f.exec(t, "INSERT INTO {db}.t VALUES (2, 'a')")
	f.exec(t, "UPDATE {db}.t SET v = 'b' WHERE k = 2")
	f.exec(t, "DELETE FROM {db}.t WHERE k = 2")
	changes := rec.waitRows(t, 3, key("t", `[2]`))
	require.Len(t, changes, 3)
	assert.JSONEq(t, `{"k": 2, "v": "a"}`, string(changes[0].After))
	assert.JSONEq(t, `{"k": 2, "v": "b"}`, string(changes[1].After))
	assert.True(t, changes[2].IsDelete())
	for i, row := range changes {
		assert.Positive(t, hlc.Compare(row.Updated, first), "change %d after the cursor", i)
		assert.False(t, row.IsResolved())
		if i > 0 {
			assert.Positive(t, hlc.Compare(row.Updated, changes[i-1].Updated), "change %d in order", i)
		}
	}

	// Once a resolved timestamp has passed the writes, the feed has
	// delivered everything it will, and nothing from before the cursor.
	rec.waitResolved(t, f.now(t))
	assert.Empty(t, rec.find(key("t", `[1]`)), "no initial scan")
	assert.Equal(t, StateRunning, feed.Health().State)
	assert.Zero(t, feed.Health().Restarts)

	// Kill the feed and write while it restarts.
	sess.kill(t, f.pool)
	f.exec(t, "INSERT INTO {db}.t VALUES (3, 'gap')")
	require.Eventually(t, func() bool { return len(rec.cursors()) == 2 },
		testTimeout, 10*time.Millisecond, "CatchUp on restart")
	second := rec.cursors()[1]
	assert.Positive(t, hlc.Compare(second, first))
	feed.waitState(t, StateRunning)
	health := feed.Health()
	assert.Equal(t, 1, health.Restarts)
	assert.Error(t, health.RestartErr)
	assert.Equal(t, second, health.Cursor)
	assert.True(t, rec.sawState(StateRestarting))
	assert.EqualValues(t, 2, sess.dials.Load(), "a new connection for the new feed")

	// The write during the restart is either behind the new cursor, so
	// a catch-up read as of it sees the row, or after it, so the new
	// feed delivers it.
	if f.count(t, "SELECT count(*) FROM {db}.t AS OF SYSTEM TIME '"+
		second.String()+"' WHERE k = 3") == 0 {
		rows := rec.waitRows(t, 1, key("t", `[3]`))
		assert.Positive(t, hlc.Compare(rows[0].Updated, second))
	} else {
		rec.waitResolved(t, f.now(t))
		assert.Empty(t, rec.find(key("t", `[3]`)))
	}

	f.exec(t, "INSERT INTO {db}.t VALUES (4, 'after')")
	rows := rec.waitRows(t, 1, key("t", `[4]`))
	assert.Positive(t, hlc.Compare(rows[0].Updated, second))
}

// TestFeedFamily checks a FAMILY target beside a plain one.
func TestFeedFamily(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, `CREATE TABLE {db}.fam (
		k INT PRIMARY KEY, a STRING, b STRING,
		FAMILY f1 (k, a), FAMILY f2 (b))`)
	f.exec(t, "CREATE TABLE {db}.plain (k INT PRIMARY KEY)")

	var rec recorder
	feed := start(t, f.config(
		Target{Table: f.table("fam"), Family: ident("f1")},
		Target{Table: f.table("plain")},
	), rec.handler())
	feed.requireStarted(t)

	f.exec(t, "INSERT INTO {db}.fam VALUES (1, 'a1', 'b1')")
	f.exec(t, "INSERT INTO {db}.plain VALUES (1)")
	rows := rec.waitRows(t, 1, key("fam.f1", `[1]`))
	assert.JSONEq(t, `{"k": 1, "a": "a1"}`, string(rows[0].After), "only the family's columns")
	rec.waitRows(t, 1, key("plain", `[1]`))

	// A change to another family produces no row.
	f.exec(t, "UPDATE {db}.fam SET b = 'b2' WHERE k = 1")
	rec.waitResolved(t, f.now(t))
	assert.Len(t, rec.find(key("fam.f1", `[1]`)), 1)

	f.exec(t, "UPDATE {db}.fam SET a = 'a2' WHERE k = 1")
	rows = rec.waitRows(t, 2, key("fam.f1", `[1]`))
	assert.JSONEq(t, `{"k": 1, "a": "a2"}`, string(rows[1].After))
	assert.Empty(t, rec.find(func(row Row) bool { return row.Table == "fam" || row.Table == "fam.f2" }))
}

// TestFeedLiveness checks that resolved rows keep an idle feed alive and
// that a feed that falls silent is restarted at a fresh cursor.
func TestFeedLiveness(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.t (k INT PRIMARY KEY)")

	var rec recorder
	var drop atomic.Bool
	cfg := f.config(Target{Table: f.table("t")})
	// Short enough for the test, long enough to cover the first
	// resolved row and the gaps between later ones on an idle table.
	cfg.Liveness = 8 * time.Second
	cfg.filter = func(Row) bool { return !drop.Load() }
	feed := start(t, cfg, rec.handler())
	feed.requireStarted(t)

	// Nothing is written: only resolved rows arrive, and they keep the
	// feed from being restarted.
	resolved := rec.waitRows(t, 3, Row.IsResolved)
	assert.Positive(t, hlc.Compare(resolved[2].Resolved, resolved[0].Resolved))
	assert.Positive(t, hlc.Compare(resolved[0].Resolved, rec.cursors()[0]))
	health := feed.Health()
	assert.Zero(t, health.Restarts)
	assert.Equal(t, resolved[len(resolved)-1].Resolved, health.Resolved)
	assert.Less(t, health.ResolvedLag, defaultResolvedLag)

	// Make the feed fall silent.
	drop.Store(true)
	require.Eventually(t, func() bool { return feed.Health().Restarts >= 1 },
		testTimeout, 10*time.Millisecond, "silent feed restarted")
	assert.ErrorIs(t, feed.Health().RestartErr, errSilent)
	drop.Store(false)

	feed.waitState(t, StateRunning)
	cursors := rec.cursors()
	require.GreaterOrEqual(t, len(cursors), 2, "CatchUp on restart")
	latest := cursors[len(cursors)-1]
	assert.Positive(t, hlc.Compare(latest, cursors[0]))
	rec.waitRows(t, 1, func(row Row) bool {
		return row.IsResolved() && hlc.Compare(row.Resolved, latest) > 0
	})
}

// TestFeedLag checks the lagged state against a skewed clock.
func TestFeedLag(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.t (k INT PRIMARY KEY)")

	var rec recorder
	var skew atomic.Int64
	cfg := f.config(Target{Table: f.table("t")})
	cfg.now = func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
	feed := start(t, cfg, rec.handler())
	feed.requireStarted(t)
	feed.waitState(t, StateRunning)

	skew.Store(int64(time.Minute))
	f.exec(t, "INSERT INTO {db}.t VALUES (1)")
	feed.waitState(t, StateLagged)
	health := feed.Health()
	assert.Equal(t, 1, health.LagEpisodes)
	assert.Greater(t, health.ResolvedLag, time.Minute)
	// State handlers hear of a change just after Feed.State reports it.
	assert.Eventually(t, func() bool { return rec.sawState(StateLagged) },
		testTimeout, 10*time.Millisecond)
	assert.False(t, StateLagged.Live())

	skew.Store(0)
	f.exec(t, "INSERT INTO {db}.t VALUES (2)")
	feed.waitState(t, StateRunning)
	assert.Equal(t, 1, feed.Health().LagEpisodes)
	assert.Zero(t, feed.Health().Restarts)
}

// TestFeedCatchUpError checks that a failing CatchUp restarts the feed
// at a fresh cursor instead of stopping it.
func TestFeedCatchUpError(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.t (k INT PRIMARY KEY)")

	failures := 2
	var rec recorder
	rec.catchUp = func(context.Context, hlc.Time) error {
		if failures > 0 {
			failures--
			// A server error that would stop the feed if the feed had
			// returned it.
			return fmt.Errorf("catch-up failed: %w", &pgconn.PgError{Code: "42P01"})
		}
		return nil
	}
	cfg := f.config(Target{Table: f.table("t")})
	cfg.BackoffInitial = 10 * time.Millisecond
	feed := start(t, cfg, rec.handler())
	feed.waitState(t, StateRunning)
	require.NoError(t, feed.Started(t.Context()))

	cursors := rec.cursors()
	require.Len(t, cursors, 3)
	assert.Positive(t, hlc.Compare(cursors[1], cursors[0]))
	assert.Positive(t, hlc.Compare(cursors[2], cursors[1]))
	health := feed.Health()
	assert.Equal(t, 2, health.Restarts)
	assert.ErrorContains(t, health.RestartErr, "catch-up failed")
	assert.Equal(t, cursors[2], health.Cursor)
	// Every attempt starts, and each failure is a state change, before the
	// first start too.
	require.Eventually(t, func() bool { return rec.sawState(StateRunning) },
		testTimeout, 10*time.Millisecond)
	assert.Equal(t, []State{StateRestarting, StateStarting, StateRestarting, StateStarting,
		StateRunning}, rec.seenStates())
}

// TestFeedPermanentErrors checks the errors that stop a feed.
func TestFeedPermanentErrors(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.t (k INT PRIMARY KEY)")
	f.exec(t, "CREATE TABLE {db}.fam (k INT PRIMARY KEY, a INT, FAMILY f1 (k), FAMILY f2 (a))")

	// requireStopped checks a feed that stops before it starts.
	requireStopped := func(t *testing.T, cfg Config, kind error) {
		t.Helper()
		var rec recorder
		var logs logRecorder
		cfg.Logger = slog.New(&logs)
		feed := start(t, cfg, rec.handler())
		err := feed.result(t)
		require.ErrorIs(t, err, ErrPermanent)
		require.ErrorIs(t, err, kind)
		permanent, ok := errors.AsType[*PermanentError](err)
		require.True(t, ok)
		assert.Equal(t, kind, permanent.Kind)
		t.Log(err)

		assert.Equal(t, err, feed.Started(t.Context()))
		assert.Equal(t, err, feed.Err())
		health := feed.Health()
		assert.Equal(t, StateStopped, health.State)
		assert.Equal(t, err, health.Err)
		assert.Zero(t, health.Restarts)
		assert.True(t, rec.sawState(StateStopped))

		// A feed that never started logs a warning, not an error: the
		// caller has the error and may fall back to polling.
		level, ok := logs.level("changefeed cannot start")
		assert.True(t, ok)
		assert.Equal(t, slog.LevelWarn, level)
		_, ok = logs.level("changefeed stopped on a permanent error")
		assert.False(t, ok)
	}

	t.Run("unknown table", func(t *testing.T) {
		t.Parallel()
		requireStopped(t, f.config(Target{Table: f.table("nope")}), ErrUnknownTarget)
	})

	t.Run("column families", func(t *testing.T) {
		t.Parallel()
		requireStopped(t, f.config(Target{Table: f.table("fam")}), ErrColumnFamilies)
	})

	t.Run("unknown family", func(t *testing.T) {
		t.Parallel()
		requireStopped(t, f.config(Target{Table: f.table("fam"), Family: ident("nope")}),
			ErrUnknownTarget)
	})

	t.Run("view", func(t *testing.T) {
		t.Parallel()
		f.exec(t, "CREATE VIEW {db}.v AS SELECT k FROM {db}.t")
		requireStopped(t, f.config(Target{Table: f.table("v")}), ErrUnsupported)
	})

	t.Run("sequence", func(t *testing.T) {
		t.Parallel()
		f.exec(t, "CREATE SEQUENCE {db}.s")
		requireStopped(t, f.config(Target{Table: f.table("s")}), ErrUnsupported)
	})

	t.Run("no select privilege", func(t *testing.T) {
		t.Parallel()
		f.exec(t, "CREATE USER IF NOT EXISTS cf_noselect")
		f.exec(t, "GRANT CONNECT ON DATABASE {db} TO cf_noselect")
		cfg := f.config(Target{Table: f.table("t")})
		cfg.ConnConfig = cfg.ConnConfig.Copy()
		cfg.ConnConfig.User = "cf_noselect"
		requireStopped(t, cfg, ErrPrivilege)
	})

	t.Run("table dropped", func(t *testing.T) {
		t.Parallel()
		f.exec(t, "CREATE TABLE {db}.dropme (k INT PRIMARY KEY)")
		var rec recorder
		var logs logRecorder
		cfg := f.config(Target{Table: f.table("dropme")})
		cfg.Logger = slog.New(&logs)
		feed := start(t, cfg, rec.handler())
		feed.requireStarted(t)
		f.exec(t, "INSERT INTO {db}.dropme VALUES (1)")
		rec.waitRows(t, 1, key("dropme", `[1]`))
		f.exec(t, "DROP TABLE {db}.dropme")

		err := feed.result(t)
		require.ErrorIs(t, err, ErrUnknownTarget)
		t.Log(err)
		assert.NoError(t, feed.Started(t.Context()), "it did start")
		assert.Equal(t, StateStopped, feed.Health().State)
		level, ok := logs.level("changefeed stopped on a permanent error")
		assert.True(t, ok)
		assert.Equal(t, slog.LevelError, level)
	})
}

// TestFeedRangefeedsDisabled runs on a new cluster, where rangefeeds are
// off, and checks that the feed stops and that wake-ups report it.
func TestFeedRangefeedsDisabled(t *testing.T) {
	t.Parallel()
	ts, pool, err := newServer(t.Context())
	require.NoError(t, err)
	t.Cleanup(ts.Stop)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(t.Context(), "CREATE TABLE t (k INT PRIMARY KEY)")
	require.NoError(t, err)

	enabled, err := RangefeedsEnabled(t.Context(), pool)
	require.NoError(t, err)
	require.False(t, enabled)

	cfg := Config{ConnConfig: pool.Config().ConnConfig, Targets: []Target{{Table: ident("t")}}}

	t.Run("check", func(t *testing.T) {
		feed, err := New(cfg)
		require.NoError(t, err)
		hub := NewWakeups(feed, DefaultDebounce)
		t.Cleanup(hub.Close)
		waker := hub.Watch(nil)
		wake, live := waker.Get()
		assert.False(t, live)

		err = feed.Run(t.Context())
		require.ErrorIs(t, err, ErrRangefeedsDisabled)
		require.ErrorIs(t, err, errRangefeedCheck, "the check, not the statement, found it")
		t.Log(err)

		// The waker is woken, from the Wakeups goroutine that watches the
		// feed's state, and reports that it is time to poll.
		require.True(t, waitClosed(wake, testTimeout), "waker woken when the feed stopped")
		_, live = waker.Get()
		assert.False(t, live)
		assert.ErrorIs(t, feed.Err(), ErrRangefeedsDisabled)
	})

	t.Run("statement", func(t *testing.T) {
		cfg := cfg
		cfg.skipRangefeedCheck = true
		feed, err := New(cfg)
		require.NoError(t, err)
		err = feed.Run(t.Context())
		require.ErrorIs(t, err, ErrRangefeedsDisabled)
		_, isPg := errors.AsType[*pgconn.PgError](err)
		assert.True(t, isPg, "the server's error")
		t.Log(err)
	})
}

// TestFeedStopper checks that a feed run by a stopper returns as soon
// as the stopper begins to stop.
// TestFeedStatementTimeout checks that a statement timeout in the
// connection settings, as a pool may have, does not end the feed.
func TestFeedStatementTimeout(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.t (k INT PRIMARY KEY)")

	var rec recorder
	cfg := f.config(Target{Table: f.table("t")})
	cfg.ConnConfig = cfg.ConnConfig.Copy()
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "2s"
	feed := start(t, cfg, rec.handler())
	feed.requireStarted(t)

	// Resolved timestamps trail the clock, so this outlasts the timeout
	// by several seconds.
	rec.waitResolved(t, hlc.From(time.Now().Add(3*time.Second)))
	assert.Zero(t, feed.Health().Restarts)
	assert.Len(t, rec.cursors(), 1)
}

func TestFeedStopper(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.t (k INT PRIMARY KEY)")

	feed, err := New(f.config(Target{Table: f.table("t")}))
	require.NoError(t, err)
	ctx := stopper.WithContext(context.Background())
	ctx.Go(func(ctx *stopper.Context) error { return feed.Run(ctx) })
	startCtx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	require.NoError(t, feed.Started(startCtx))

	begin := time.Now()
	ctx.Stop(time.Hour)
	require.NoError(t, ctx.Wait())
	assert.Less(t, time.Since(begin), 10*time.Second, "did not wait for the grace period")
	assert.Equal(t, StateClosed, feed.Health().State)
	assert.Nil(t, feed.Err())
}

// TestFeedRetriesStart checks that a feed that cannot connect keeps
// trying, and that Started reports ErrClosed when its context ends.
func TestFeedRetriesStart(t *testing.T) {
	t.Parallel()
	connConfig, err := pgx.ParseConfig("postgres://root@127.0.0.1:1/defaultdb?connect_timeout=1")
	require.NoError(t, err)
	feed, err := New(Config{
		ConnConfig:     connConfig,
		Targets:        []Target{{Table: ident("t")}},
		BackoffInitial: time.Millisecond,
		BackoffMax:     5 * time.Millisecond,
	})
	require.NoError(t, err)
	var rec recorder
	feed.Subscribe(rec.handler())
	ctx, cancel := context.WithCancel(t.Context())
	errs := make(chan error, 1)
	go func() { errs <- feed.Run(ctx) }()

	// Started reports the first attempt's failure; the feed retries.
	err = feed.Started(t.Context())
	require.ErrorIs(t, err, ErrNotStarted)
	assert.NotErrorIs(t, err, ErrPermanent)
	assert.ErrorContains(t, err, "dial changefeed connection")
	t.Log(err)

	require.Eventually(t, func() bool { return feed.Health().Restarts >= 3 },
		testTimeout, time.Millisecond)
	health := feed.Health()
	assert.Contains(t, []State{StateStarting, StateRestarting}, health.State)
	assert.Error(t, health.RestartErr)
	assert.Nil(t, health.Err)
	assert.True(t, rec.sawState(StateRestarting))
	assert.True(t, rec.sawState(StateStarting))

	cancel()
	require.NoError(t, <-errs)
	assert.ErrorIs(t, feed.Started(t.Context()), ErrClosed)
	assert.Equal(t, StateClosed, feed.Health().State)
	assert.Error(t, feed.Run(t.Context()), "Run only once")
}

// TestSubscribe checks adding and removing handlers, without a cluster.
func TestSubscribe(t *testing.T) {
	r := require.New(t)
	connConfig, err := pgx.ParseConfig("postgres://root@127.0.0.1:1/defaultdb")
	r.NoError(err)
	feed, err := New(Config{ConnConfig: connConfig, Targets: []Target{{Table: ident("t")}}})
	r.NoError(err)

	var a, b recorder
	removeA := feed.Subscribe(a.handler())
	feed.Subscribe(b.handler())

	cursor := hlc.From(time.Now())
	attempt := feed.begin(cursor)
	t.Cleanup(func() { feed.end(attempt) }) // Stops the lag timer.
	r.NoError(feed.catchUp(t.Context(), cursor))
	feed.deliver(attempt, Row{Table: "t", Key: json.RawMessage(`[1]`), Updated: cursor.Next()})
	removeA()
	removeA()
	feed.deliver(attempt, Row{Table: "t", Key: json.RawMessage(`[2]`), Updated: cursor.Next()})

	r.Equal([]hlc.Time{cursor}, a.cursors())
	r.Equal([]hlc.Time{cursor}, b.cursors())
	r.Len(a.find(func(Row) bool { return true }), 1)
	r.Len(b.find(func(Row) bool { return true }), 2)
	// The first row confirmed the start.
	r.True(b.sawState(StateRunning))
	state, _ := feed.State()
	r.Equal(StateRunning, state)
	r.NoError(feed.Started(t.Context()))

	// A late startup timer for an ended feed changes nothing.
	feed.restart(errors.New("boom"), 0)
	feed.confirm(attempt)
	state, _ = feed.State()
	r.Equal(StateRestarting, state)
}
