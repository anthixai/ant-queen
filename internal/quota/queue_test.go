package quota

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// oneAtATime is a queue for a key that may run one request at once.
type oneAtATime struct {
	*Queue
	t   *testing.T
	rpm int
}

func newOneAtATime(t *testing.T, wait time.Duration, limit int) oneAtATime {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { client.Close() })
	return oneAtATime{Queue: NewQueue(&Limiter{client}, wait, limit), t: t, rpm: 100}
}

func (q oneAtATime) take(ctx context.Context, id string) (func(), error) {
	return q.Acquire(ctx, Ask{Key: "key", ID: id, RPM: q.rpm, Concurrency: 1, TTL: time.Minute, Ticket: id})
}

func (q oneAtATime) mustTake(id string) func() {
	q.t.Helper()
	release, err := q.take(q.t.Context(), id)
	if err != nil {
		q.t.Fatalf("%s: %v", id, err)
	}
	return release
}

func (q oneAtATime) untilWaiting(n int) {
	q.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); q.Waiting() != n; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			q.t.Fatalf("%d requests wait, want %d", q.Waiting(), n)
		}
	}
}

func TestQueuedRequestsRunInArrivalOrder(t *testing.T) {
	q := newOneAtATime(t, 10*time.Second, 5)
	release := q.mustTake("running")
	ids := []string{"first", "second", "third"}
	served := make(chan string, len(ids))
	for i, id := range ids {
		go func() {
			release, err := q.take(t.Context(), id)
			if err != nil {
				served <- err.Error()
				return
			}
			served <- id
			release()
		}()
		q.untilWaiting(i + 1)
	}
	for ticket, want := range map[string]int{"first": 1, "second": 2, "third": 3, "running": 0, "": 0} {
		if got := q.Place("key", ticket).Position; got != want {
			t.Errorf("%q is at position %d, want %d", ticket, got, want)
		}
	}
	if got := q.Place("another key", "first").Position; got != 0 {
		t.Errorf("another key sees position %d", got)
	}
	if len(served) != 0 {
		t.Fatal("a request ran beside the one that holds the only slot")
	}
	release()
	var order []string
	for range ids {
		order = append(order, <-served)
	}
	if !slices.Equal(order, ids) {
		t.Fatalf("served in order %v", order)
	}
	q.untilWaiting(0)
}

func TestQueueRefusesAfterTheWait(t *testing.T) {
	q := newOneAtATime(t, 100*time.Millisecond, 5)
	defer q.mustTake("running")()
	started := time.Now()
	if _, err := q.take(t.Context(), "late"); !errors.Is(err, ErrLimit) {
		t.Fatal(err)
	}
	if waited := time.Since(started); waited < 100*time.Millisecond {
		t.Fatalf("refused after %v", waited)
	}
}

func TestQueueRefusesAtOnce(t *testing.T) {
	refusedAtOnce := func(t *testing.T, q oneAtATime) {
		t.Helper()
		started := time.Now()
		if _, err := q.take(t.Context(), "refused"); !errors.Is(err, ErrLimit) {
			t.Fatal(err)
		}
		if waited := time.Since(started); waited > 5*time.Second {
			t.Fatalf("refused after %v", waited)
		}
	}
	t.Run("without a wait", func(t *testing.T) {
		q := newOneAtATime(t, 0, 5)
		defer q.mustTake("running")()
		refusedAtOnce(t, q)
	})
	t.Run("when the line is full", func(t *testing.T) {
		q := newOneAtATime(t, time.Minute, 1)
		defer q.mustTake("running")()
		ctx, leave := context.WithCancel(t.Context())
		defer leave()
		go func() { _, _ = q.take(ctx, "waiting") }()
		q.untilWaiting(1)
		refusedAtOnce(t, q)
	})
	t.Run("over the rate limit", func(t *testing.T) {
		q := newOneAtATime(t, time.Minute, 5)
		q.rpm = 1
		q.mustTake("done")()
		refusedAtOnce(t, q)
	})
}

func TestCallerWhoLeavesTheQueueTakesNoSlot(t *testing.T) {
	q := newOneAtATime(t, time.Minute, 5)
	release := q.mustTake("running")
	ctx, leave := context.WithCancel(t.Context())
	left := make(chan error, 1)
	go func() {
		_, err := q.take(ctx, "leaving")
		left <- err
	}()
	q.untilWaiting(1)
	leave()
	if err := <-left; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	q.untilWaiting(0)
	release()
	q.mustTake("next")()
}

func TestLineMovesUpWhenACallerLeaves(t *testing.T) {
	q := newOneAtATime(t, time.Minute, 5)
	release := q.mustTake("running")
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	go func() { _, _ = q.take(ctx, "leaving") }()
	q.untilWaiting(1)
	served := make(chan error, 1)
	go func() {
		release, err := q.take(t.Context(), "staying")
		if err == nil {
			release()
		}
		served <- err
	}()
	q.untilWaiting(2)
	leave()
	q.untilWaiting(1)
	if got := q.Place("key", "staying").Position; got != 1 {
		t.Errorf("position %d after the one ahead left", got)
	}
	release()
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestEstimateWait(t *testing.T) {
	for _, c := range []struct {
		position, concurrency int
		held, want            time.Duration
	}{
		{1, 5, 10 * time.Second, 2 * time.Second},
		{4, 5, 10 * time.Second, 8 * time.Second},
		{3, 1, 5 * time.Second, 15 * time.Second},
		{3, 5, 0, 0},
	} {
		if got := estimateWait(c.position, c.concurrency, c.held); got != c.want {
			t.Errorf("position %d of %d slots held %v: %v, want %v", c.position, c.concurrency, c.held, got, c.want)
		}
	}
}

func TestExpectedWaitComesFromFinishedRequestsAndEndsWithTheQueueWait(t *testing.T) {
	q := newOneAtATime(t, time.Minute, 5)
	release := q.mustTake("running")
	defer release()
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	go func() { _, _ = q.take(ctx, "waiting") }()
	q.untilWaiting(1)
	if got := q.Place("key", "waiting").Wait; got != 0 {
		t.Errorf("expects %v before any request finished", got)
	}
	q.learn("key", 8*time.Second)
	if got := q.Place("key", "waiting").Wait; got != 8*time.Second {
		t.Errorf("expects %v after one request of 8s", got)
	}
	q.learn("key", 16*time.Second)
	if got := q.Place("key", "waiting").Wait; got != 10*time.Second {
		t.Errorf("expects %v after a slower request", got)
	}
	q.learn("key", time.Hour)
	if got := q.Place("key", "waiting").Wait; got <= 0 || got > time.Minute {
		t.Errorf("expects %v, longer than it may wait", got)
	}
}
