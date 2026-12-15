# Moving polling consumers onto `changefeed`

This note sketches how three common shapes of polling code move onto
this package. Each starts from one shared feed per process:

```go
feed, err := changefeed.New(changefeed.Config{
	ConnConfig: pool.Config().ConnConfig, // Each feed start dials its own connection.
	Targets: []changefeed.Target{
		{Table: jobsTable},
		{Table: itemsTable, Family: ident("state")}, // One family of a multi-family table.
	},
})
if err != nil {
	return err
}
// Subscribe handlers and create Wakeups before Run, so they get the first CatchUp.
wakeups := changefeed.NewWakeups(feed, changefeed.DefaultDebounce)
// ... set up the consumers below, then:
go func() { _ = feed.Run(ctx) }() // Or stopper: ctx.Go(func(ctx *stopper.Context) error { return feed.Run(ctx) })
```

`feed.Run` returns a `*changefeed.PermanentError` if the feed can never
run: rangefeeds disabled, no `SELECT` on a target, an unknown table, or
a multi-family table without a family. Wake-ups then report "not live"
for good, and consumers keep polling. Keep the polling path. The feed
makes polling rare, but it is still needed.

What every consumer keeps:

- **Its timers.** A feed reports writes, not time passing. A due time,
  a lease expiry or a retry backoff still needs a timer, and so does
  polling while the feed is not live.
- **Its reads.** A wake-up says "something you watch changed", not
  what. The consumer re-reads the table, as before.
- **Get before read.** Call `Waker.Get` before the read that might
  find nothing to do. A change committed after the read then closes
  the channel.

## 1. A tailer that delivers rows

A consumer that follows other processes' writes row by row, with its
own ordering, gap filling and fan-out to subscribers, subscribes a
`Handler` directly:

```go
feed.Subscribe(changefeed.Handler{
	// Each attempt, before its rows: resync every subscriber from the
	// table AS OF SYSTEM TIME cursor, and follow the feed from there. The
	// read and the feed meet without overlap or gap. (If the reading
	// gateway reports that cursor "is in the future", its clock is far
	// behind: retry shortly rather than read at the current time, which
	// would leave a gap.)
	CatchUp: func(ctx context.Context, cursor hlc.Time) error {
		t.resyncAndFollow(cursor)
		return nil
	},
	// Must not block: publish into bounded per-key buffers that drop
	// and make the subscriber re-read when full. A change can come
	// again after newer ones, so skip a row whose Updated is not after
	// the version already published for its key.
	Row: func(row changefeed.Row) {
		if row.IsResolved() {
			t.checkLag(row.Resolved) // Optional: the feed already tracks resolved lag.
			return
		}
		t.publish(row.Table, row.Key, row.After, row.Updated)
	},
	// CatchUp runs while the feed is starting. If that attempt fails, the
	// feed moves to restarting, and the next attempt calls CatchUp again.
	// Handler calls are ordered, so State never races CatchUp.
	State: func(state changefeed.State) {
		switch state {
		case changefeed.StateStarting:
			// The next CatchUp switches subscribers to the feed.
		case changefeed.StateRunning:
			t.follow() // Back from lagged.
		default:
			t.serveFromTable() // Restarting, lagged, stopped or closed.
		}
	},
})
// Once Run is running (see above):
switch err := feed.Started(ctx); {
case err == nil:
case errors.Is(err, changefeed.ErrPermanent):
	t.fallBackToPolling(err) // For good: the feed has stopped.
case errors.Is(err, changefeed.ErrNotStarted):
	// The first attempt failed and the feed retries in the background.
	// Subscribers are served from the table until a CatchUp.
default:
	return err // ctx ended.
}
```

State calls are prompt for restarts, which happen between attempts
while no handler runs. A lag that another subscriber's blocked handler
causes reaches State only once that handler returns. If that matters,
also watch `Feed.State()` from a goroutine of your own, as `Wakeups`
does. Two goroutines that apply states can then race, so apply a state
from the watcher only while its change channel is still open.

**Drops** the dedicated connection, cursor read, statement and option
choice, run/restart/attempt loop with backoff, liveness timer, error
classification, restart and resolved-lag counters, HLC cursor type and
envelope decoding. In an existing production tailer that was about 350
lines, plus their tests; the handlers and state mapping added back
about 140. **Keeps** decoding of its own tables' `After` JSON, per-key
buffers and de-duplication by `Row.Updated`, gap and tail checks, table
reads and the switch to polling. A tailer with its own row-level lag
check (from `Row.Updated`) also keeps that check, its own state and its
lag-episode count.

## 2. A queue worker

Before: an idle worker calls `Acquire` about every 100 ms, plus jitter,
whether or not anything was enqueued. After: it sleeps until a change
to the queue table wakes it, or until the earliest due time it knows
of.

```go
// Once per process: every idle worker shares one Waker.
ready := wakeups.Watch(func(row changefeed.Row) bool {
	return row.Table == "jobs" && !row.IsDelete() // An insert or update may make work available.
})

// In each worker:
for {
	wake, live := ready.Get() // Before Acquire.
	job, nextDue, err := queue.Acquire(ctx)
	if err != nil {
		backOff(ctx)
		continue
	}
	if job != nil {
		process(ctx, job)
		continue
	}
	delay := pollInterval // Wake-ups may be late or missing.
	if live {
		delay = safetyInterval // e.g. 30 s: a backstop, not the latency path.
	}
	if !nextDue.IsZero() {
		delay = min(delay, time.Until(nextDue)) // Delayed jobs, retries, lease expiries.
	}
	select {
	case <-wake:
	case <-time.After(delay):
	case <-ctx.Done():
		return
	}
}
```

**Drops** the fixed short sleep and its jitter, about 10 lines. It
**adds** about 15 lines of feed wiring per process and a few lines per
loop for the due-time timer. The gain is not lines. While the queue is
quiet, idle workers stop querying (ten `Acquire` calls a second per
worker at a 100 ms poll). Work is picked up at feed latency (tens of
milliseconds) instead of within one poll interval. One enqueue wakes
every idle worker sharing the Waker. If that is too many, wake fewer
workers on the consumer side.

## 3. A blocking `Wait`

Before: re-read every poll interval (250 ms to 30 s) until a row
reaches some state. After: re-read when that row changes.

```go
func Wait(ctx context.Context, id uuid.UUID) (State, error) {
	waker := wakeups.Watch(func(row changefeed.Row) bool {
		if row.Table != "requests" { // Cheap test first.
			return false
		}
		var key []string // Decode: the feed writes JSON with spaces.
		return json.Unmarshal(row.Key, &key) == nil && len(key) == 1 && key[0] == id.String()
	})
	defer waker.Close()
	for {
		wake, live := waker.Get()
		state, err := readState(ctx, id)
		if err != nil || state.Done() {
			return state, err
		}
		delay := pollInterval
		if live {
			delay = safetyInterval
		}
		select {
		case <-wake:
		case <-time.After(delay):
		case <-ctx.Done():
			return State{}, ctx.Err()
		}
	}
}
```

A wait on other rows (for example "every child of X has finished")
matches on `After` instead. Decode only the needed column, and only for
rows of the right table:
``var after struct{ Parent string `json:"parent_id"` }``.

**Drops** the ticker, about 4 lines, and adds about as many. The line
count is roughly even. The gain is latency (one poll interval down to
feed latency) and load (one read per relevant change instead of one per
interval per waiter). Concurrent waits each run their predicate on every
change to the targets. Keep predicates cheap, or share a Waker between
waits on the same thing.

## Before turning it on

- `SET CLUSTER SETTING kv.rangefeed.enabled = true` (off on a new
  self-hosted cluster), and `GRANT SELECT` on the targets to the
  consumer's user. Neither the `CHANGEFEED` privilege nor a license is
  needed.
- Every process receives every change to the targets. Avoid targeting
  tables with a high write rate, and keep bulk deletes off the feed:
  run them in a session with `SET disable_changefeed_replication = true`
  issued before `BEGIN` (`SET LOCAL` has no effect), or give row-level
  TTL `ttl_disable_changefeed_replication = true`.
- Do not add a column family to a watched single-family table. That
  stops every feed with `ErrColumnFamilies`.
