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
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/field-eng-powertools/hlc"
	"github.com/cockroachdb/field-eng-powertools/retry"
	"github.com/cockroachdb/field-eng-powertools/stopper"
	"github.com/jackc/pgx/v5"
)

// ErrClosed is returned by [Feed.Started] if the feed's context ended
// before a feed started.
var ErrClosed = errors.New("changefeed closed")

// errSilent ends a feed that delivered no row within the liveness
// timeout.
var errSilent = errors.New("changefeed fell silent")

// State is what a [Feed] is doing.
type State string

// Feed states.
const (
	// StateStarting is a feed that has not started yet. It stays in this
	// state, retrying with backoff, until a first feed starts or a
	// permanent error stops it.
	StateStarting State = "starting"
	// StateRunning is a feed that is delivering changes as they commit.
	StateRunning State = "running"
	// StateLagged is a running feed whose resolved timestamp trails the
	// clock by more than [Config.ResolvedLag], because the cluster is
	// behind or because handlers hold the feed up: changes still arrive,
	// but late.
	StateLagged State = "lagged"
	// StateRestarting is a feed that failed or fell silent and is
	// waiting to start again at a fresh cursor.
	StateRestarting State = "restarting"
	// StateStopped is a feed that stopped on a permanent error, which
	// [Feed.Err] returns. It does not start again.
	StateStopped State = "stopped"
	// StateClosed is a feed whose context ended.
	StateClosed State = "closed"
)

// Live reports whether a feed in this state delivers changes as they
// commit, so that a consumer may wait for the feed instead of reading
// the table.
func (s State) Live() bool { return s == StateRunning }

// Health describes a [Feed], for health checks and metrics.
type Health struct {
	State State
	Since time.Time // When State began.
	// Cursor is where the current, or last, feed started.
	Cursor hlc.Time
	// Resolved is the feed's last resolved timestamp, or Cursor before
	// the first one arrives.
	Resolved hlc.Time
	// ResolvedLag is how far Resolved trails the local clock.
	ResolvedLag time.Duration
	// Restarts counts feed restarts, including failed first starts.
	Restarts int
	// LagEpisodes counts the times a running feed became lagged.
	LagEpisodes int
	// RestartErr is the error that caused the latest restart.
	RestartErr error
	// Err is the permanent error, once the feed has stopped.
	Err error
}

// Handler receives a feed's events. Every function is optional.
//
// A feed calls its handlers one at a time, never concurrently, and
// waits for each call to return. A handler must therefore not block: a
// slow handler delays every other handler and the feed itself. Hand
// long work to another goroutine, or fan rows out through buffers that
// drop and make the consumer re-read when full, as [Wakeups] does with
// notifications. A feed whose handlers hold it up is no longer live:
// once its resolved timestamp trails the clock by [Config.ResolvedLag],
// [Feed.State] and [Feed.Health] report [StateLagged] even while a
// handler is still running, but State handlers hear of it only once
// that handler returns.
type Handler struct {
	// CatchUp is called each time a feed starts, the first time
	// included, once the feed's cursor is taken and before its
	// statement runs. The feed will deliver every change committed
	// after cursor, so CatchUp is where a consumer re-reads what a
	// restart may have missed: everything up to cursor. A read AS OF
	// SYSTEM TIME cursor meets the feed exactly, on any gateway. A read
	// at the current time overlaps the feed only if the reading
	// gateway's clock has passed cursor, which a gateway whose clock
	// trails the feed's may not have, so prefer AS OF SYSTEM TIME
	// cursor. The new feed's rows reach Row only after every CatchUp has
	// returned.
	//
	// If CatchUp returns an error, the feed restarts with backoff at a
	// fresh cursor and calls every CatchUp again; such an error never
	// stops the feed. The feed is shared, so the restart takes it down
	// for every subscriber, and a CatchUp that keeps failing keeps it
	// down. Return an error only for a failure that a later attempt may
	// not repeat, such as a failed read.
	CatchUp func(ctx context.Context, cursor hlc.Time) error
	// Row receives every decoded row, changes and resolved timestamps,
	// in the order the feed delivers them. The feed delivers each change
	// at least once. The first delivery of each change to a key comes in
	// timestamp order, but a change may be delivered again later, after
	// newer changes to the same key, for example after a range split. A
	// consumer that keeps the latest version of a key must therefore
	// ignore a row whose Updated is not after the version it holds.
	// Changes to different keys are not ordered relative to each other.
	Row func(row Row)
	// State is called with the feed's state when it changes. Calls
	// never repeat a state, but a state that lasts only briefly may be
	// skipped. Like every handler call, it waits for the call in
	// progress, so it comes late while any handler blocks. A consumer
	// that must learn promptly that the feed is no longer live should
	// watch [Feed.State] from a goroutine of its own, as [Wakeups] does.
	State func(state State)
}

// subscription wraps a Handler so that it can be removed by identity.
type subscription struct {
	h Handler
}

// Feed runs one sinkless changefeed over its targets, restarting it at
// a fresh cursor when it fails or falls silent, and hands every row to
// its handlers. One Feed per process can serve any number of
// consumers through [Feed.Subscribe] and [Wakeups].
type Feed struct {
	cfg  Config
	stmt string

	// handlers is replaced, never modified, so a dispatch can use it
	// without a lock. subscribeMu serializes the replacements.
	handlers    atomic.Pointer[[]*subscription]
	subscribeMu sync.Mutex

	// dispatchMu serializes handler calls and state changes: rows and
	// restarts on the Run goroutine, startup confirmation and the lag
	// check on timers.
	dispatchMu sync.Mutex
	// notified is the state last passed to the State handlers. It is
	// guarded by dispatchMu.
	notified State

	ran     atomic.Bool
	started chan struct{} // Closed when a feed first starts.
	done    chan struct{} // Closed when Run returns.

	mu struct {
		sync.Mutex
		state   State
		since   time.Time
		changed chan struct{} // Closed and replaced on each state change.
		// attempt identifies the feed in progress. It changes when one
		// begins and when one ends, so a late startup timer can tell that
		// its feed is gone.
		attempt     uint64
		confirmed   bool // The feed in progress has started.
		everStarted bool
		// lagTimer checks the resolved lag of the feed in progress, which
		// rows do too, so that a feed whose handlers hold it up still
		// becomes lagged.
		lagTimer    *time.Timer
		cursor      hlc.Time
		resolved    hlc.Time
		restarts    int
		lagEpisodes int
		restartErr  error
		err         error
	}
}

// New validates the configuration and returns a Feed, which does
// nothing until [Feed.Run] is called.
func New(cfg Config) (*Feed, error) {
	if err := cfg.sanitize(); err != nil {
		return nil, err
	}
	f := &Feed{
		cfg:     cfg,
		stmt:    cfg.statement(),
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
	f.handlers.Store(&[]*subscription{})
	f.notified = StateStarting
	f.mu.state = StateStarting
	f.mu.since = cfg.now()
	f.mu.changed = make(chan struct{})
	return f, nil
}

// Subscribe adds a handler and returns a function that removes it. A
// handler added while a feed is running receives that feed's later
// rows, but no CatchUp until the next start, so its consumer must make
// its own initial read after Subscribe returns. Subscribe before
// calling [Feed.Run] to receive the first CatchUp. A call in progress
// may still complete after the removal function returns.
func (f *Feed) Subscribe(h Handler) (unsubscribe func()) {
	sub := &subscription{h: h}
	f.subscribeMu.Lock()
	defer f.subscribeMu.Unlock()
	next := append(slices.Clone(*f.handlers.Load()), sub)
	f.handlers.Store(&next)
	return sync.OnceFunc(func() {
		f.subscribeMu.Lock()
		defer f.subscribeMu.Unlock()
		next := slices.DeleteFunc(slices.Clone(*f.handlers.Load()),
			func(s *subscription) bool { return s == sub })
		f.handlers.Store(&next)
	})
}

// Run runs the feed until its context ends or it stops on a permanent
// error. It returns nil when the context ends, and a
// [*PermanentError] otherwise. If ctx is a [*stopper.Context], Run
// returns as soon as the stopper begins stopping: a feed has nothing to
// drain. Run may be called only once.
func (f *Feed) Run(ctx context.Context) error {
	if !f.ran.CompareAndSwap(false, true) {
		return errors.New("changefeed: Run called more than once")
	}
	defer close(f.done)

	stopping := stopper.From(ctx).Stopping()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-stopping:
			cancel()
		case <-ctx.Done():
		}
	}()

	backoff := f.newBackoff()
	for {
		progressed, err := f.attempt(ctx)
		if ctx.Err() != nil {
			f.finish(StateClosed, nil)
			return nil
		}
		if kind := Classify(err); kind != nil {
			permanent, ok := errors.AsType[*PermanentError](err)
			if !ok {
				permanent = &PermanentError{Kind: kind, Err: err}
			}
			f.cfg.Logger.Error("changefeed stopped on a permanent error", "error", permanent)
			f.finish(StateStopped, permanent)
			return permanent
		}
		if progressed {
			backoff = f.newBackoff()
		}
		delay, _ := backoff.Next()
		delay = delay*3/4 + rand.N(delay/2+1)
		f.restart(err, delay)

		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			f.finish(StateClosed, nil)
			return nil
		}
	}
}

// newBackoff returns the restart delays: exponential, without limit.
func (f *Feed) newBackoff() retry.Backoff {
	backoff, err := retry.NewExpBackoff(f.cfg.BackoffInitial, f.cfg.BackoffMax, 0)
	if err != nil {
		// sanitize checked the arguments.
		panic(err)
	}
	return backoff
}

// attempt runs one feed from a fresh cursor on a new connection until it
// fails, ctx ends or it falls silent. It reports whether the feed
// delivered a resolved timestamp, which proves it made progress.
func (f *Feed) attempt(ctx context.Context) (progressed bool, _ error) {
	// A gateway that does not answer must not hold up the restart.
	setupCtx, cancelSetup := context.WithTimeout(ctx, f.cfg.Liveness)
	defer cancelSetup()
	conn, err := f.cfg.Dial(setupCtx, f.cfg.ConnConfig.Copy())
	if err != nil {
		return false, fmt.Errorf("dial changefeed connection: %w", err)
	}
	// The connection serves this feed only: ending the feed closes it.
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()

	// A pool's connection settings may include a statement timeout,
	// which would cancel the feed's statement: it never ends.
	if _, err := conn.Exec(setupCtx, "SET statement_timeout = 0"); err != nil {
		return false, fmt.Errorf("clear statement timeout: %w", err)
	}

	if !f.cfg.skipRangefeedCheck {
		enabled, err := RangefeedsEnabled(setupCtx, conn)
		switch {
		case err != nil:
			// Reading the setting takes a privilege that the feed does not
			// need, so leave the decision to the statement.
			f.cfg.Logger.Debug("could not check kv.rangefeed.enabled", "error", err)
		case !enabled:
			return false, errRangefeedCheck
		}
	}

	// Read the cursor on the feed's own gateway, so that it is never
	// ahead of the gateway's clock.
	var cursor hlc.Time
	if err := conn.QueryRow(setupCtx, "SELECT cluster_logical_timestamp()::STRING").
		Scan(&cursor); err != nil {
		return false, fmt.Errorf("read changefeed cursor: %w", err)
	}
	attempt := f.begin(cursor)
	defer f.end(attempt)

	// The statement blocks until the feed's first row, which may take
	// seconds on an idle table, so the catch-up runs before it. The
	// cursor fixes what the feed delivers, whenever it starts.
	if err := f.catchUp(ctx, cursor); err != nil {
		return false, &catchUpError{cursor: cursor.String(), err: err}
	}

	feedCtx, cancelFeed := context.WithCancelCause(ctx)
	defer cancelFeed(nil)
	liveness := time.AfterFunc(f.cfg.Liveness, func() { cancelFeed(errSilent) })
	defer liveness.Stop()
	startup := time.AfterFunc(f.cfg.Startup, func() { f.confirm(attempt) })
	defer startup.Stop()

	rows, err := conn.Query(feedCtx, f.stmt, pgx.QueryExecModeExec, cursor.String())
	if err != nil {
		return false, f.feedError(feedCtx, err)
	}
	// Closing rows waits for the statement to end, so cancel it first.
	defer func() {
		cancelFeed(nil)
		rows.Close()
	}()
	for rows.Next() {
		var table *string
		var key, value []byte
		if err := rows.Scan(&table, &key, &value); err != nil {
			return progressed, fmt.Errorf("scan changefeed row: %w", err)
		}
		row, err := decodeRow(table, key, value)
		if err != nil {
			// Restart rather than drop the row: the catch-up after the
			// restart covers it.
			return progressed, err
		}
		if f.cfg.filter != nil && !f.cfg.filter(row) {
			continue
		}
		// Time spent in handlers is not the server's silence.
		liveness.Stop()
		if row.IsResolved() {
			progressed = true
		}
		f.deliver(attempt, row)
		liveness.Reset(f.cfg.Liveness)
	}
	return progressed, f.feedError(feedCtx, rows.Err())
}

// feedError names why a feed ended.
func (f *Feed) feedError(feedCtx context.Context, err error) error {
	if cause := context.Cause(feedCtx); errors.Is(cause, errSilent) {
		return fmt.Errorf("%w: no row for %s", errSilent, f.cfg.Liveness)
	}
	if err == nil {
		return errors.New("changefeed ended")
	}
	return err
}

// begin records a feed starting at cursor and returns its attempt
// number.
func (f *Feed) begin(cursor hlc.Time) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mu.attempt++
	f.mu.confirmed = false
	f.mu.cursor = cursor
	f.mu.resolved = cursor
	return f.mu.attempt
}

// end marks the feed of the given attempt as over, so that a startup
// or lag timer that fires late does nothing.
func (f *Feed) end(attempt uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mu.attempt == attempt {
		f.mu.attempt++
	}
	if f.mu.lagTimer != nil {
		f.mu.lagTimer.Stop()
		f.mu.lagTimer = nil
	}
}

// catchUp calls every handler's CatchUp.
func (f *Feed) catchUp(ctx context.Context, cursor hlc.Time) error {
	f.dispatchMu.Lock()
	defer f.dispatchMu.Unlock()
	for _, sub := range *f.handlers.Load() {
		if sub.h.CatchUp == nil {
			continue
		}
		if err := sub.h.CatchUp(ctx, cursor); err != nil {
			return err
		}
	}
	return nil
}

// confirm marks the feed of the given attempt as started, if it is
// still in progress.
func (f *Feed) confirm(attempt uint64) {
	f.dispatchMu.Lock()
	defer f.dispatchMu.Unlock()
	f.confirmLocked(attempt)
}

// confirmLocked is confirm with dispatchMu held.
func (f *Feed) confirmLocked(attempt uint64) {
	f.mu.Lock()
	if f.mu.attempt != attempt || f.mu.confirmed {
		f.mu.Unlock()
		return
	}
	f.mu.confirmed = true
	first := !f.mu.everStarted
	f.mu.everStarted = true
	restarts, cursor := f.mu.restarts, f.mu.cursor
	f.enterLocked(StateRunning)
	f.armLagLocked(attempt, f.cfg.now())
	f.mu.Unlock()

	if first {
		close(f.started)
		f.cfg.Logger.Debug("changefeed started", "cursor", cursor)
	} else {
		f.cfg.Logger.Info("changefeed restarted", "cursor", cursor, "restarts", restarts)
	}
	f.notifyState()
}

// deliver runs the lag check on a row and hands it to the handlers.
func (f *Feed) deliver(attempt uint64, row Row) {
	f.dispatchMu.Lock()
	defer f.dispatchMu.Unlock()
	f.confirmLocked(attempt)

	now := f.cfg.now()
	f.mu.Lock()
	if row.IsResolved() && hlc.Compare(row.Resolved, f.mu.resolved) > 0 {
		f.mu.resolved = row.Resolved
		f.armLagLocked(attempt, now)
	}
	lag := now.Sub(f.mu.resolved.Wall())
	var next State
	switch {
	case lag > f.cfg.ResolvedLag && f.mu.state == StateRunning:
		next = StateLagged
		f.mu.lagEpisodes++
	case lag <= f.cfg.ResolvedLag && f.mu.state == StateLagged:
		next = StateRunning
		f.armLagLocked(attempt, now)
	}
	changed := next != "" && f.enterLocked(next)
	f.mu.Unlock()

	if changed {
		f.logLag(next, lag)
	}
	f.notifyState()
	for _, sub := range *f.handlers.Load() {
		if sub.h.Row != nil {
			sub.h.Row(row)
		}
	}
}

// armLagLocked schedules a lag check for when the feed's resolved
// timestamp, unless it advances first, will trail the clock by more
// than [Config.ResolvedLag]. f.mu must be held.
func (f *Feed) armLagLocked(attempt uint64, now time.Time) {
	delay := f.mu.resolved.Wall().Add(f.cfg.ResolvedLag).Sub(now) + time.Millisecond
	if f.mu.lagTimer != nil {
		f.mu.lagTimer.Reset(delay)
		return
	}
	f.mu.lagTimer = time.AfterFunc(delay, func() { f.checkLag(attempt) })
}

// checkLag moves a running feed whose resolved timestamp has fallen
// behind to the lagged state. Unlike the check in deliver, it does not
// wait for a row, so it catches a feed whose handlers hold it up.
func (f *Feed) checkLag(attempt uint64) {
	now := f.cfg.now()
	f.mu.Lock()
	if f.mu.attempt != attempt || f.mu.state != StateRunning {
		// Rows move a lagged feed back to running, and arm the check again.
		f.mu.Unlock()
		return
	}
	lag := now.Sub(f.mu.resolved.Wall())
	if lag <= f.cfg.ResolvedLag {
		f.armLagLocked(attempt, now)
		f.mu.Unlock()
		return
	}
	f.mu.lagEpisodes++
	f.enterLocked(StateLagged)
	f.mu.Unlock()

	f.logLag(StateLagged, lag)
	f.dispatchMu.Lock()
	defer f.dispatchMu.Unlock()
	f.notifyState()
}

// logLag logs a move between the running and lagged states.
func (f *Feed) logLag(state State, lag time.Duration) {
	if state == StateLagged {
		f.cfg.Logger.Warn("changefeed is behind", "resolved_lag", lag)
	} else {
		f.cfg.Logger.Info("changefeed is current again", "resolved_lag", lag)
	}
}

// restart records a failed feed before the delay until the next one.
func (f *Feed) restart(err error, delay time.Duration) {
	f.dispatchMu.Lock()
	defer f.dispatchMu.Unlock()
	f.mu.Lock()
	f.mu.attempt++
	f.mu.restarts++
	f.mu.restartErr = err
	wasLive := f.mu.state == StateRunning || f.mu.state == StateLagged
	firstFailure := f.mu.restarts == 1
	if f.mu.everStarted {
		f.enterLocked(StateRestarting)
	}
	f.mu.Unlock()

	if wasLive || firstFailure {
		f.cfg.Logger.Warn("changefeed restarting", "error", err, "delay", delay)
	} else {
		f.cfg.Logger.Debug("changefeed restart failed", "error", err, "delay", delay)
	}
	f.notifyState()
}

// finish records the end of Run.
func (f *Feed) finish(state State, err error) {
	f.dispatchMu.Lock()
	defer f.dispatchMu.Unlock()
	f.mu.Lock()
	f.mu.attempt++
	f.mu.err = err
	f.enterLocked(state)
	f.mu.Unlock()
	f.notifyState()
}

// enterLocked moves to state and reports whether it changed. f.mu must
// be held.
func (f *Feed) enterLocked(state State) bool {
	if f.mu.state == state {
		return false
	}
	f.mu.state = state
	f.mu.since = f.cfg.now()
	close(f.mu.changed)
	f.mu.changed = make(chan struct{})
	return true
}

// notifyState calls every handler's State with the current state, if
// it differs from the last one they were given. It reads the state
// afresh, so that a notification delayed behind a handler cannot report
// a state the feed has since left. dispatchMu must be held.
func (f *Feed) notifyState() {
	state, _ := f.State()
	if state == f.notified {
		return
	}
	f.notified = state
	for _, sub := range *f.handlers.Load() {
		if sub.h.State != nil {
			sub.h.State(state)
		}
	}
}

// Done returns a channel that is closed when [Feed.Run] returns.
func (f *Feed) Done() <-chan struct{} { return f.done }

// Err returns the permanent error the feed stopped on, or nil.
func (f *Feed) Err() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mu.err
}

// Health reports the feed's state and counters.
func (f *Feed) Health() Health {
	now := f.cfg.now()
	f.mu.Lock()
	defer f.mu.Unlock()
	health := Health{
		State:       f.mu.state,
		Since:       f.mu.since,
		Cursor:      f.mu.cursor,
		Resolved:    f.mu.resolved,
		Restarts:    f.mu.restarts,
		LagEpisodes: f.mu.lagEpisodes,
		RestartErr:  f.mu.restartErr,
		Err:         f.mu.err,
	}
	if !health.Resolved.IsZero() {
		health.ResolvedLag = now.Sub(health.Resolved.Wall())
	}
	return health
}

// Started blocks until a feed has started for the first time, and then
// returns nil. It returns the permanent error if the feed stops before
// it starts, [ErrClosed] if the feed's context ends first, and ctx's
// error if ctx ends first. A feed has started once its statement has run
// for [Config.Startup] without an error, or has delivered a row.
func (f *Feed) Started(ctx context.Context) error {
	select {
	case <-f.started:
		return nil
	case <-f.done:
		select {
		case <-f.started:
			return nil
		default:
		}
		if err := f.Err(); err != nil {
			return err
		}
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// State returns the feed's current state and a channel that is closed
// when it next changes.
func (f *Feed) State() (State, <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mu.state, f.mu.changed
}

// A Querier runs a query that returns one row. It is satisfied by
// *pgx.Conn, *pgxpool.Pool and pgx.Tx.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// RangefeedsEnabled reports whether the cluster setting
// kv.rangefeed.enabled is on, as changefeeds require. Reading the
// setting requires the VIEWCLUSTERSETTING or MODIFYCLUSTERSETTING
// privilege, which a changefeed does not, so an error says nothing
// about whether a feed can run. A [Feed] runs this check before each
// start, stops on false and ignores an error.
func RangefeedsEnabled(ctx context.Context, q Querier) (bool, error) {
	var enabled bool
	err := q.QueryRow(ctx, "SHOW CLUSTER SETTING kv.rangefeed.enabled").Scan(&enabled)
	return enabled, err
}
