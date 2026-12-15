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
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach-go/v2/testserver"
	"github.com/cockroachdb/field-eng-powertools/hlc"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// testTimeout bounds every wait in these tests. The first resolved row
// arrives four to seven seconds after a feed starts, so waits that need
// one are long.
const testTimeout = 45 * time.Second

// ident is a trivial SQL identifier.
type ident string

// String implements [fmt.Stringer].
func (i ident) String() string { return string(i) }

var _ fmt.Stringer = ident("")

// shared is a test server, with rangefeeds enabled, used by every test
// that does not need a cluster of its own.
var shared struct {
	once sync.Once
	ts   testserver.TestServer
	pool *pgxpool.Pool
	err  error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if shared.pool != nil {
		shared.pool.Close()
	}
	if shared.ts != nil {
		shared.ts.Stop()
	}
	os.Exit(code)
}

// newServer starts a test server and returns a pool connected to it as
// root.
func newServer(ctx context.Context) (testserver.TestServer, *pgxpool.Pool, error) {
	ts, err := testserver.NewTestServer()
	if err != nil {
		return nil, nil, err
	}
	pool, err := pgxpool.New(ctx, ts.PGURL().String())
	if err != nil {
		ts.Stop()
		return nil, nil, err
	}
	return ts, pool, nil
}

// fixture is a database of its own on the shared server.
type fixture struct {
	pool *pgxpool.Pool
	db   string
}

var (
	nonIdent  = regexp.MustCompile(`[^a-z0-9_]+`)
	databases atomic.Int32 // Keeps database names unique under -count.
)

// newFixture creates a database for the calling test on the shared
// server.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	shared.once.Do(func() {
		ctx := context.Background()
		shared.ts, shared.pool, shared.err = newServer(ctx)
		if shared.err == nil {
			_, shared.err = shared.pool.Exec(ctx, "SET CLUSTER SETTING kv.rangefeed.enabled = true")
		}
	})
	require.NoError(t, shared.err)
	db := fmt.Sprintf("cf_%s_%d",
		nonIdent.ReplaceAllString(strings.ToLower(t.Name()), "_"), databases.Add(1))
	_, err := shared.pool.Exec(t.Context(), "CREATE DATABASE "+db)
	require.NoError(t, err)
	return &fixture{pool: shared.pool, db: db}
}

// table returns the qualified name of a table in the fixture's database.
func (f *fixture) table(name string) ident {
	return ident(f.db + ".public." + name)
}

// exec runs a statement in which {db} stands for the fixture's database.
func (f *fixture) exec(t *testing.T, stmt string, args ...any) {
	t.Helper()
	_, err := f.pool.Exec(t.Context(), strings.ReplaceAll(stmt, "{db}", f.db), args...)
	require.NoError(t, err)
}

// now returns the cluster's current HLC time.
func (f *fixture) now(t *testing.T) hlc.Time {
	t.Helper()
	var now hlc.Time
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT cluster_logical_timestamp()").Scan(&now))
	return now
}

// count runs a SELECT count(*) query in which {db} stands for the
// fixture's database.
func (f *fixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.pool.QueryRow(t.Context(),
		strings.ReplaceAll(query, "{db}", f.db), args...).Scan(&n))
	return n
}

// config returns a feed configuration for the fixture's server.
func (f *fixture) config(targets ...Target) Config {
	return Config{ConnConfig: f.pool.Config().ConnConfig, Targets: targets}
}

// sessions is a dial seam that records each feed connection's session,
// so that a test can kill the feed from the server side.
type sessions struct {
	latest atomic.Value // string
	dials  atomic.Int32
}

func (s *sessions) dial(ctx context.Context, config *pgx.ConnConfig) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	var session string
	if err := conn.QueryRow(ctx, "SHOW session_id").Scan(&session); err != nil {
		_ = conn.Close(ctx)
		return nil, err
	}
	s.latest.Store(session)
	s.dials.Add(1)
	return conn, nil
}

// kill cancels the latest feed connection's session.
func (s *sessions) kill(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	session, _ := s.latest.Load().(string)
	require.NotEmpty(t, session)
	_, err := pool.Exec(t.Context(), "CANCEL SESSION $1", session)
	require.NoError(t, err)
}

// recorder is a Handler that records everything it receives.
type recorder struct {
	mu       sync.Mutex
	catchUps []hlc.Time
	rows     []Row
	arrivals []time.Time // When each row arrived.
	states   []State
	// catchUp, if set, runs at the end of each CatchUp and supplies its
	// error.
	catchUp func(ctx context.Context, cursor hlc.Time) error
}

func (r *recorder) handler() Handler {
	return Handler{
		CatchUp: func(ctx context.Context, cursor hlc.Time) error {
			r.mu.Lock()
			r.catchUps = append(r.catchUps, cursor)
			fn := r.catchUp
			r.mu.Unlock()
			if fn != nil {
				return fn(ctx, cursor)
			}
			return nil
		},
		Row: func(row Row) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.rows = append(r.rows, row)
			r.arrivals = append(r.arrivals, time.Now())
		},
		State: func(state State) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.states = append(r.states, state)
		},
	}
}

// cursors returns the cursors CatchUp has been called with.
func (r *recorder) cursors() []hlc.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]hlc.Time(nil), r.catchUps...)
}

// find returns the rows that match.
func (r *recorder) find(match func(Row) bool) []Row {
	r.mu.Lock()
	defer r.mu.Unlock()
	var found []Row
	for _, row := range r.rows {
		if match(row) {
			found = append(found, row)
		}
	}
	return found
}

// lastArrival returns when the last matching row arrived.
func (r *recorder) lastArrival(match func(Row) bool) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	var last time.Time
	for i, row := range r.rows {
		if match(row) {
			last = r.arrivals[i]
		}
	}
	return last
}

// waitRows waits until n rows match and returns them.
func (r *recorder) waitRows(t *testing.T, n int, match func(Row) bool) []Row {
	t.Helper()
	var found []Row
	require.Eventually(t, func() bool {
		found = r.find(match)
		return len(found) >= n
	}, testTimeout, 10*time.Millisecond, "waiting for %d rows", n)
	return found
}

// waitResolved waits for a resolved timestamp at or after ts, after
// which every change up to ts has been delivered.
func (r *recorder) waitResolved(t *testing.T, ts hlc.Time) {
	t.Helper()
	r.waitRows(t, 1, func(row Row) bool {
		return row.IsResolved() && hlc.Compare(row.Resolved, ts) >= 0
	})
}

// seenStates returns the states the handler was told of, in order.
func (r *recorder) seenStates() []State {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.states)
}

// logRecorder is a slog.Handler that records every message.
type logRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (l *logRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (l *logRecorder) Handle(_ context.Context, record slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, record.Clone())
	return nil
}

func (l *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *logRecorder) WithGroup(string) slog.Handler { return l }

// level returns the level of the first message with the given text.
func (l *logRecorder) level(message string) (slog.Level, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, record := range l.records {
		if record.Message == message {
			return record.Level, true
		}
	}
	return 0, false
}

// sawState reports whether the handler was told of the state.
func (r *recorder) sawState(state State) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.states, state)
}

// key returns a row matcher for a table and a primary key given as
// JSON, e.g. `[1]`.
func key(table, keyJSON string) func(Row) bool {
	return func(row Row) bool {
		return row.Table == table && jsonEqual(row.Key, keyJSON)
	}
}

// jsonEqual compares JSON values regardless of formatting.
func jsonEqual(raw json.RawMessage, expected string) bool {
	var a, b any
	if json.Unmarshal(raw, &a) != nil || json.Unmarshal([]byte(expected), &b) != nil {
		return false
	}
	return reflect.DeepEqual(a, b)
}

// running is a feed whose Run is in progress.
type running struct {
	*Feed
	errs chan error // Receives Run's result.
}

// start runs a feed with the given handlers until the test ends.
func start(t *testing.T, cfg Config, handlers ...Handler) *running {
	t.Helper()
	feed, err := New(cfg)
	require.NoError(t, err)
	for _, h := range handlers {
		feed.Subscribe(h)
	}
	return run(t, feed)
}

// run runs a feed until the test ends.
func run(t *testing.T, feed *Feed) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{Feed: feed, errs: make(chan error, 1)}
	go func() { r.errs <- feed.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-feed.Done():
		case <-time.After(testTimeout):
			t.Error("Run did not return")
		}
	})
	return r
}

// requireStarted waits for the feed's first start. A first attempt
// that fails on a transient error is logged, and the feed's retries
// waited for.
func (r *running) requireStarted(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	err := r.Started(ctx)
	if errors.Is(err, ErrNotStarted) {
		t.Logf("first attempt failed: %v", err)
		r.waitState(t, StateRunning)
		return
	}
	require.NoError(t, err)
}

// waitState waits until the feed is in the state.
func (r *running) waitState(t *testing.T, state State) {
	t.Helper()
	require.Eventually(t, func() bool {
		current, _ := r.State()
		return current == state
	}, testTimeout, 10*time.Millisecond, "waiting for state %s", state)
}

// result waits for Run's result.
func (r *running) result(t *testing.T) error {
	t.Helper()
	select {
	case err := <-r.errs:
		return err
	case <-time.After(testTimeout):
		t.Fatal("Run did not return")
		return nil
	}
}
