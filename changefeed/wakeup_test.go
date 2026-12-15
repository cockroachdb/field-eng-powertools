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
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/field-eng-powertools/hlc"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// isClosed reports whether a wake-up channel has been closed.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// waitClosed waits up to d for a wake-up channel to close.
func waitClosed(ch <-chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	}
}

// idleFeed returns a feed that is never run, for driving its handlers
// directly.
func idleFeed(t *testing.T) *Feed {
	t.Helper()
	connConfig, err := pgx.ParseConfig("postgres://root@127.0.0.1:1/defaultdb")
	require.NoError(t, err)
	feed, err := New(Config{ConnConfig: connConfig, Targets: []Target{{Table: ident("t")}}})
	require.NoError(t, err)
	return feed
}

func change(k int) Row {
	return Row{Table: "t", Key: json.RawMessage(fmt.Sprintf("[%d]", k)), Updated: hlc.New(1, 0)}
}

// TestWakerDebounce drives a Wakeups without a cluster to check the
// debounce: a leading wake-up at once, one trailing wake-up for a
// burst, and nothing more.
func TestWakerDebounce(t *testing.T) {
	const debounce = 200 * time.Millisecond
	a := assert.New(t)
	feed := idleFeed(t)
	hub := NewWakeups(feed, debounce)
	t.Cleanup(hub.Close)
	waker := hub.Watch(nil)

	wake, live := waker.Get()
	a.False(live, "the feed has not started")
	a.False(isClosed(wake))

	// The first change wakes at once.
	hub.row(change(1))
	a.True(isClosed(wake), "leading wake-up")
	leading := time.Now()

	// A burst within the interval yields one trailing wake-up at its end.
	wake, _ = waker.Get()
	for k := range 5 {
		hub.row(change(k))
	}
	a.False(isClosed(wake), "debounced")
	a.True(waitClosed(wake, time.Second), "trailing wake-up")
	a.GreaterOrEqual(time.Since(leading), debounce*3/4)

	// Nothing more without further changes, or for resolved rows.
	wake, _ = waker.Get()
	hub.row(Row{Resolved: hlc.New(2, 0)})
	a.False(waitClosed(wake, 2*debounce), "no further wake-up")

	// A change after a quiet interval wakes at once again.
	hub.row(change(1))
	a.True(isClosed(wake))

	// A closed waker is not woken, and its pending wake-up is dropped.
	wake, _ = waker.Get()
	hub.row(change(1))
	waker.Close()
	a.False(waitClosed(wake, 2*debounce))
}

// TestWakeupsFilterAndState checks predicates, the undebounced
// wake-ups on catch-up and state changes, and Close, without a cluster.
func TestWakeupsFilterAndState(t *testing.T) {
	a := assert.New(t)
	feed := idleFeed(t)
	hub := NewWakeups(feed, 0)
	one := hub.Watch(key("t", `[1]`))
	two := hub.Watch(key("t", `[2]`))

	wakeOne, _ := one.Get()
	wakeTwo, _ := two.Get()
	hub.row(change(1))
	a.True(isClosed(wakeOne))
	a.False(isClosed(wakeTwo))

	// Without debouncing, every change wakes.
	wakeOne, _ = one.Get()
	hub.row(change(1))
	a.True(isClosed(wakeOne))

	// A start wakes every waker, so that consumers re-read.
	wakeOne, _ = one.Get()
	wakeTwo, _ = two.Get()
	cursor := hlc.From(time.Now())
	attempt := feed.begin(cursor)
	t.Cleanup(func() { feed.end(attempt) }) // Stops the lag timer.
	a.NoError(feed.catchUp(t.Context(), cursor))
	a.True(isClosed(wakeOne))
	a.True(isClosed(wakeTwo))

	// So does a state change, after which the feed is live.
	wakeOne, live := one.Get()
	a.False(live)
	feed.confirm(attempt)
	a.True(waitClosed(wakeOne, time.Second))
	_, live = one.Get()
	a.True(live)

	// Closing the hub wakes every waker, which then reports not live.
	wakeTwo, _ = two.Get()
	hub.Close()
	hub.Close()
	a.True(isClosed(wakeTwo))
	wakeTwo, live = two.Get()
	a.False(live)
	feed.deliver(attempt, change(2))
	a.False(isClosed(wakeTwo), "unsubscribed")
}

// TestWakeups runs wake-ups over a real feed: matching writes wake their
// waker, a burst is debounced, and a restart wakes everyone.
func TestWakeups(t *testing.T) {
	t.Parallel()
	const debounce = 250 * time.Millisecond
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.q (k INT PRIMARY KEY, v INT NOT NULL DEFAULT 0)")

	var rec recorder
	var sess sessions
	cfg := f.config(Target{Table: f.table("q")})
	cfg.Dial = sess.dial
	feed, err := New(cfg)
	require.NoError(t, err)
	hub := NewWakeups(feed, debounce)
	t.Cleanup(hub.Close)
	isKey := func(k int) func(Row) bool {
		return func(row Row) bool {
			if row.Table != "q" {
				return false
			}
			var key []int
			return json.Unmarshal(row.Key, &key) == nil && len(key) == 1 && key[0] == k
		}
	}
	one := hub.Watch(isKey(1))
	two := hub.Watch(isKey(2))

	feed.Subscribe(rec.handler())
	_, live := one.Get()
	assert.False(t, live)

	r := run(t, feed)
	r.requireStarted(t)
	r.waitState(t, StateRunning)

	// A matching write wakes only its waker.
	wakeOne, live := one.Get()
	require.True(t, live)
	wakeTwo, _ := two.Get()
	f.exec(t, "INSERT INTO {db}.q (k) VALUES (1)")
	require.True(t, waitClosed(wakeOne, testTimeout), "write woke its waker")
	rec.waitResolved(t, f.now(t))
	assert.False(t, isClosed(wakeTwo), "write did not wake another waker")

	// A burst of writes is debounced.
	var mu sync.Mutex
	var wakeups []time.Time
	done := make(chan struct{})
	var counter sync.WaitGroup
	counter.Go(func() {
		for {
			wake, _ := two.Get()
			select {
			case <-wake:
				mu.Lock()
				wakeups = append(wakeups, time.Now())
				mu.Unlock()
			case <-done:
				return
			}
		}
	})
	const writes = 30
	f.exec(t, "INSERT INTO {db}.q (k) VALUES (2)")
	for range writes {
		f.exec(t, "UPDATE {db}.q SET v = v + 1 WHERE k = 2")
	}
	rec.waitRows(t, writes+1, isKey(2))
	rec.waitResolved(t, f.now(t))
	time.Sleep(2 * debounce)
	close(done)
	counter.Wait()

	mu.Lock()
	defer mu.Unlock()
	t.Logf("%d changes, %d wake-ups", writes+1, len(wakeups))
	require.NotEmpty(t, wakeups)
	assert.Less(t, len(wakeups), writes+1, "fewer wake-ups than changes")
	for i := 1; i < len(wakeups); i++ {
		assert.GreaterOrEqual(t, wakeups[i].Sub(wakeups[i-1]), debounce*3/4,
			"wake-up %d at least a debounce interval after the previous one", i)
	}
	assert.False(t, wakeups[len(wakeups)-1].Before(rec.lastArrival(isKey(2))),
		"a wake-up after the last change")

	// A restart wakes every waker; it is live again once running.
	wakeOne, _ = one.Get()
	wakeTwo, _ = two.Get()
	sess.kill(t, f.pool)
	assert.True(t, waitClosed(wakeOne, testTimeout))
	assert.True(t, waitClosed(wakeTwo, testTimeout))
	require.Eventually(t, func() bool { return len(rec.cursors()) == 2 },
		testTimeout, 10*time.Millisecond)
	r.waitState(t, StateRunning)
	_, live = one.Get()
	assert.True(t, live)
}

// TestWakeupsBlockedHandler checks that a handler that holds the feed
// up makes the feed lagged, and its wakers not live, without waiting for
// the handler to return.
func TestWakeupsBlockedHandler(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.exec(t, "CREATE TABLE {db}.t (k INT PRIMARY KEY)")

	cfg := f.config(Target{Table: f.table("t")})
	cfg.Resolved = 200 * time.Millisecond
	// Resolved timestamps trail the clock by the closed timestamp target
	// duration, three seconds by default.
	cfg.ResolvedLag = 6 * time.Second
	feed, err := New(cfg)
	require.NoError(t, err)
	hub := NewWakeups(feed, 0)
	t.Cleanup(hub.Close)
	waker := hub.Watch(nil)

	var states []State
	var statesMu sync.Mutex
	var block atomic.Bool
	unblock := make(chan struct{})
	feed.Subscribe(Handler{
		Row: func(Row) {
			if block.Load() {
				<-unblock
			}
		},
		State: func(state State) {
			statesMu.Lock()
			defer statesMu.Unlock()
			states = append(states, state)
		},
	})
	r := run(t, feed)
	release := sync.OnceFunc(func() { close(unblock) })
	t.Cleanup(release) // Before the feed's cleanup, which waits for Run.
	r.requireStarted(t)
	r.waitState(t, StateRunning)
	wake, live := waker.Get()
	require.True(t, live)

	blocked := time.Now()
	block.Store(true)
	r.waitState(t, StateLagged)
	t.Logf("lagged %s after the handler blocked", time.Since(blocked))
	assert.True(t, waitClosed(wake, time.Second), "the state change woke the waker")
	_, live = waker.Get()
	assert.False(t, live)
	assert.Equal(t, 1, feed.Health().LagEpisodes)

	block.Store(false)
	release()
	r.waitState(t, StateRunning)
	_, live = waker.Get()
	assert.True(t, live)
	assert.Zero(t, feed.Health().Restarts)

	statesMu.Lock()
	defer statesMu.Unlock()
	t.Logf("states: %v", states)
	for i := 1; i < len(states); i++ {
		assert.NotEqual(t, states[i-1], states[i], "state %d repeats", i)
	}
}
