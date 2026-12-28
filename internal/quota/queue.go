package quota

import (
	"context"
	"slices"
	"sync"
	"time"
)

const (
	queuePoll     = 50 * time.Millisecond
	acquireBudget = 3 * time.Second
)

// Queue lets a request over its key's concurrency limit wait for a slot instead of being refused at once.
// Requests of one key are served in arrival order within this process; several gateway processes share the
// limit through Redis, but not the order or the positions.
type Queue struct {
	limiter *Limiter
	wait    time.Duration
	limit   int

	mu    sync.Mutex
	lines map[string][]*waiter
	// held is how long a request of the key keeps its slot, averaged with more weight on recent ones.
	held map[string]time.Duration
}

// waiter is one request in its key's line. first is closed when it reaches the front, where it asks for a slot.
type waiter struct {
	ticket      string
	concurrency int
	until       time.Time
	first       chan struct{}
}

// Ask is a request for one of a key's slots.
type Ask struct {
	Key, ID          string
	RPM, Concurrency int
	// TTL is when the slot is given back if nobody releases it.
	TTL time.Duration
	// Ticket is a name the caller chose to follow its request with Place; it may be empty.
	Ticket string
}

// NewQueue holds at most limit requests per key, each for at most wait. A zero wait refuses at once.
func NewQueue(l *Limiter, wait time.Duration, limit int) *Queue {
	return &Queue{limiter: l, wait: wait, limit: limit, lines: map[string][]*waiter{}, held: map[string]time.Duration{}}
}

// Acquire is Limiter.Acquire that waits while the key is at its concurrency limit. The request rate limit still
// refuses at once: its window is a minute, longer than a caller should be held. When the caller leaves, the
// error is ctx's.
func (q *Queue) Acquire(ctx context.Context, ask Ask) (func(), error) {
	if q.wait <= 0 {
		return q.limiter.Acquire(ctx, ask.Key, ask.ID, ask.RPM, ask.Concurrency, ask.TTL)
	}
	release, e := q.acquireOrWait(ctx, ask)
	if e != nil {
		return nil, e
	}
	started := time.Now()
	return func() {
		q.learn(ask.Key, time.Since(started))
		release()
	}, nil
}

func (q *Queue) acquireOrWait(ctx context.Context, ask Ask) (func(), error) {
	if !q.hasLine(ask.Key) {
		release, e := q.limiter.Acquire(ctx, ask.Key, ask.ID, ask.RPM, ask.Concurrency, ask.TTL)
		if e != ErrConcurrency {
			return release, e
		}
	}
	w := q.join(ask)
	if w == nil {
		return nil, ErrConcurrency
	}
	defer q.leave(ask.Key, w)

	timeout := time.NewTimer(q.wait)
	defer timeout.Stop()
	select {
	case <-w.first:
	case <-timeout.C:
		return nil, ErrConcurrency
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	poll := time.NewTicker(queuePoll)
	defer poll.Stop()
	for {
		release, e := q.attempt(ctx, ask)
		if e != ErrConcurrency {
			return release, e
		}
		select {
		case <-poll.C:
		case <-timeout.C:
			return nil, ErrConcurrency
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// attempt asks once for a slot and does not let the caller's leaving interrupt the question: Redis may already
// have granted the slot, which would then stay taken until its lease ends.
func (q *Queue) attempt(ctx context.Context, ask Ask) (func(), error) {
	asking, stop := context.WithTimeout(context.WithoutCancel(ctx), acquireBudget)
	defer stop()
	release, e := q.limiter.Acquire(asking, ask.Key, ask.ID, ask.RPM, ask.Concurrency, ask.TTL)
	if e == nil && ctx.Err() != nil {
		release()
		return nil, ctx.Err()
	}
	return release, e
}

func (q *Queue) hasLine(key string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.lines[key]) > 0
}

// join adds a request to the end of the key's line, or returns nil when the line is full.
func (q *Queue) join(ask Ask) *waiter {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.lines[ask.Key]) >= q.limit {
		return nil
	}
	w := &waiter{ticket: ask.Ticket, concurrency: ask.Concurrency, until: time.Now().Add(q.wait), first: make(chan struct{})}
	q.lines[ask.Key] = append(q.lines[ask.Key], w)
	if len(q.lines[ask.Key]) == 1 {
		close(w.first)
	}
	return w
}

func (q *Queue) leave(key string, w *waiter) {
	q.mu.Lock()
	defer q.mu.Unlock()
	line := q.lines[key]
	place := slices.Index(line, w)
	line = slices.Delete(line, place, place+1)
	if len(line) == 0 {
		delete(q.lines, key)
		return
	}
	q.lines[key] = line
	if place == 0 {
		close(line[0].first)
	}
}

func (q *Queue) learn(key string, held time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if known, ok := q.held[key]; ok {
		held = (3*known + held) / 4
	}
	q.held[key] = held
}

// Place is where a request waits.
type Place struct {
	// Position in the key's line, 1 being next. It is 0 when the request does not wait: it already runs, it is
	// over, or another gateway process holds it.
	Position int
	// Wait is about how long until its turn. It is 0 while no request of the key has finished yet to judge by.
	Wait time.Duration
}

// Place finds the key's waiting request with this ticket.
func (q *Queue) Place(key, ticket string) Place {
	if ticket == "" {
		return Place{}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	line := q.lines[key]
	i := slices.IndexFunc(line, func(w *waiter) bool { return w.ticket == ticket })
	if i < 0 {
		return Place{}
	}
	w := line[i]
	return Place{Position: i + 1, Wait: min(estimateWait(i+1, w.concurrency, q.held[key]), max(0, time.Until(w.until)))}
}

// estimateWait assumes the key's slots become free evenly: one every held/concurrency.
func estimateWait(position, concurrency int, held time.Duration) time.Duration {
	return time.Duration(position) * held / time.Duration(max(1, concurrency))
}

// Waiting is how many requests wait for a slot, over all keys.
func (q *Queue) Waiting() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	total := 0
	for _, line := range q.lines {
		total += len(line)
	}
	return total
}
