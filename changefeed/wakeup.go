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
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/field-eng-powertools/hlc"
	"github.com/cockroachdb/field-eng-powertools/notify"
)

// DefaultDebounce is a debounce interval for [NewWakeups]: a burst of
// changes wakes each [Waker] at most ten times a second.
const DefaultDebounce = 100 * time.Millisecond

// Wakeups turns a feed's rows into wake-ups for consumers that would
// otherwise poll a table on a short interval, such as a worker waiting
// for queued work or a call waiting for a row to reach some state. Each
// consumer watches the rows it cares about through a [Waker] and
// re-reads the table when woken.
//
// Wake-ups never block the feed: a waker's channel is closed, not sent
// to, and changes that arrive while a consumer is busy merge into one
// wake-up. Every waker is also woken each time the feed starts, so that
// consumers re-read what a restart may have missed, and each time the
// feed's state changes, so that consumers learn when to poll instead.
// A re-read at the current time on a gateway whose clock trails the
// feed's can miss a change committed within that skew before the
// feed's cursor; the consumer's safety interval covers it.
type Wakeups struct {
	feed        *Feed
	debounce    time.Duration
	unsubscribe func()
	closed      atomic.Bool
	stop        chan struct{} // Closed by Close.

	// wakers is replaced, never modified, so that the feed can match rows
	// without a lock. mu serializes the replacements.
	wakers atomic.Pointer[[]*Waker]
	mu     sync.Mutex
}

// NewWakeups subscribes to feed and returns a Wakeups whose wakers are
// debounced: a waker fires at once on a matching row, and then at most
// once per debounce interval while matching rows keep arriving, the
// last time after the last of them. Zero disables debouncing. See
// [DefaultDebounce]. Call [Wakeups.Close] to release it before the feed
// ends.
func NewWakeups(feed *Feed, debounce time.Duration) *Wakeups {
	w := &Wakeups{feed: feed, debounce: debounce, stop: make(chan struct{})}
	w.wakers.Store(&[]*Waker{})
	w.unsubscribe = feed.Subscribe(Handler{
		CatchUp: func(context.Context, hlc.Time) error {
			w.wakeAll()
			return nil
		},
		Row: w.row,
	})
	// Take the channel now: a state change after NewWakeups returns must
	// wake the wakers, however late the goroutine starts.
	_, changed := feed.State()
	go w.watchState(changed)
	return w
}

// watchState wakes every waker each time the feed's state changes,
// starting with the change that closes changed. It watches the state
// itself, rather than through a Handler, so that wakers learn that the
// feed is lagged even while a handler holds the feed up.
func (w *Wakeups) watchState(changed <-chan struct{}) {
	for {
		select {
		case <-changed:
		case <-w.feed.Done():
			// The feed's last state change came before Done.
			w.wakeAll()
			return
		case <-w.stop:
			return
		}
		// Take the next channel before waking, so that a change while the
		// consumers re-read wakes them again.
		_, changed = w.feed.State()
		w.wakeAll()
	}
}

// Watch returns a Waker that is woken by changes for which match
// returns true; a nil match matches every change. The feed calls match
// for every change, deletes included, while it delivers the row, so it
// must be fast and must not block: compare Row.Table first, and decode
// Row.Key or Row.After only for rows of the right table. Consumers that wait for
// the same thing should share one Waker; any number of goroutines may
// wait on it.
func (w *Wakeups) Watch(match func(Row) bool) *Waker {
	k := &Waker{hub: w, match: match}
	w.mu.Lock()
	defer w.mu.Unlock()
	next := append(slices.Clone(*w.wakers.Load()), k)
	w.wakers.Store(&next)
	return k
}

// Close unsubscribes from the feed. Every waker is woken one last time,
// and then reports that the feed is not live, so that its consumers
// poll.
func (w *Wakeups) Close() {
	if w.closed.Swap(true) {
		return
	}
	close(w.stop)
	w.unsubscribe()
	w.wakeAll()
}

// remove forgets a waker.
func (w *Wakeups) remove(k *Waker) {
	w.mu.Lock()
	defer w.mu.Unlock()
	next := slices.DeleteFunc(slices.Clone(*w.wakers.Load()),
		func(other *Waker) bool { return other == k })
	w.wakers.Store(&next)
}

// row wakes the wakers that match a change.
func (w *Wakeups) row(row Row) {
	if row.IsResolved() {
		return
	}
	for _, k := range *w.wakers.Load() {
		if k.match == nil || k.match(row) {
			k.offer()
		}
	}
}

// wakeAll wakes every waker at once, bypassing the debounce.
func (w *Wakeups) wakeAll() {
	for _, k := range *w.wakers.Load() {
		k.wake.Notify()
	}
}

// A Waker delivers debounced wake-ups for the changes it watches. Use
// it as follows, calling Get before reading the table so that a change
// committed after the read is sure to wake the consumer:
//
//	for {
//		wake, live := waker.Get()
//		if done := check(ctx); done {
//			return
//		}
//		delay := pollInterval // Wake-ups may be late or missing.
//		if live {
//			delay = safetyInterval // Wake-ups are reliable.
//		}
//		select {
//		case <-wake:
//		case <-time.After(delay):
//		case <-ctx.Done():
//			return
//		}
//	}
type Waker struct {
	hub   *Wakeups
	match func(Row) bool
	wake  notify.Var[struct{}]

	mu     sync.Mutex
	last   time.Time   // When the last debounced wake-up fired.
	timer  *time.Timer // A pending trailing wake-up.
	closed bool
}

// Get returns a channel that is closed at the next wake-up, and whether
// the feed is live, i.e. delivering changes as they commit. While it is
// not (the feed is starting, restarting, lagged, stopped or closed),
// wake-ups may be late or never come, and the consumer should poll at
// its usual interval. The channel is also closed whenever the feed's
// state changes, so a consumer waiting on a long timer learns that it
// should poll. Once the feed has stopped on a permanent error,
// [Feed.Err] reports it and Get never again reports live: poll instead.
func (k *Waker) Get() (wake <-chan struct{}, live bool) {
	// Take the channel before reading the state: a state change after
	// the read then closes the channel.
	_, wake = k.wake.Get()
	state, _ := k.hub.feed.State()
	return wake, state.Live() && !k.hub.closed.Load()
}

// Close stops the waker. Channels returned by Get are not closed by it.
func (k *Waker) Close() {
	k.hub.remove(k)
	k.mu.Lock()
	defer k.mu.Unlock()
	k.closed = true
	if k.timer != nil {
		k.timer.Stop()
		k.timer = nil
	}
}

// offer wakes the waker for a matching change: at once, unless it woke
// less than a debounce interval ago, in which case a trailing wake-up
// fires at the end of that interval.
func (k *Waker) offer() {
	now := time.Now()
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed || k.timer != nil {
		// A pending trailing wake-up covers this change too.
		return
	}
	if wait := k.last.Add(k.hub.debounce).Sub(now); wait > 0 {
		k.timer = time.AfterFunc(wait, k.fire)
		return
	}
	k.last = now
	k.wake.Notify()
}

// fire delivers a trailing wake-up.
func (k *Waker) fire() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.timer = nil
	if k.closed {
		return
	}
	k.last = time.Now()
	k.wake.Notify()
}
