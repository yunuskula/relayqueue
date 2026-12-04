package queue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func fresh(t *testing.T) *Store {
	t.Helper()
	p := filepath.Join(t.TempDir(), "queue.sqlite")
	s, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}
func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestEnqueueReplayAndAtomicConflict(t *testing.T) {
	s := fresh(t)
	ctx := context.Background()
	initial := []Event{{"z", "alpha"}, {"x", "beta"}}
	requireOK(t, s.Enqueue(ctx, initial))
	requireOK(t, s.Enqueue(ctx, initial))
	if err := s.Enqueue(ctx, []Event{{"new", "alpha"}, {"x", "wrong"}}); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err := s.Enqueue(ctx, []Event{{"new", "alpha"}, {"   ", "beta"}}); err == nil {
		t.Fatal("accepted invalid event")
	}
	j, err := s.Claim(ctx, time.Hour)
	requireOK(t, err)
	if j.ID != "z" {
		t.Fatalf("expected first insert, got %+v", j)
	}
	st, err := s.Status(ctx)
	requireOK(t, err)
	if st.Jobs != 2 {
		t.Fatal(st)
	}
}

func TestFencingAndExactlyOnceAfterTakeover(t *testing.T) {
	s := fresh(t)
	ctx := context.Background()
	requireOK(t, s.Enqueue(ctx, []Event{{"a", "counter"}}))
	old, err := s.Claim(ctx, time.Minute)
	requireOK(t, err)
	if err = s.ack(ctx, old); !errors.Is(err, ErrStale) {
		t.Fatal("ack without receipt", err)
	}
	requireOK(t, s.apply(ctx, old, nil))
	// Advance just this lease to expiration. No test depends on the wall-clock race.
	_, err = s.db.Exec("UPDATE jobs SET available_ms=0")
	requireOK(t, err)
	if err = s.apply(ctx, old, nil); !errors.Is(err, ErrStale) {
		t.Fatal("expired apply", err)
	}
	next, err := s.Claim(ctx, time.Minute)
	requireOK(t, err)
	if next.Generation != 2 {
		t.Fatal(next)
	}
	if err = s.apply(ctx, old, nil); !errors.Is(err, ErrStale) {
		t.Fatal("old generation applied", err)
	}
	if err = s.ack(ctx, old); !errors.Is(err, ErrStale) {
		t.Fatal("old generation acknowledged", err)
	}
	requireOK(t, s.apply(ctx, next, nil))
	requireOK(t, s.ack(ctx, next))
	st, err := s.Status(ctx)
	requireOK(t, err)
	if st != (Status{1, 1, 1, 1, 2}) {
		t.Fatal(st)
	}
}

func TestMaterializationFailureRollsBackReceipt(t *testing.T) {
	s := fresh(t)
	ctx := context.Background()
	requireOK(t, s.Enqueue(ctx, []Event{{"a", "counter"}}))
	_, err := s.db.Exec("CREATE TRIGGER fail BEFORE INSERT ON totals BEGIN SELECT RAISE(ABORT,'forced'); END")
	requireOK(t, err)
	j, err := s.Claim(ctx, time.Minute)
	requireOK(t, err)
	if err = s.apply(ctx, j, nil); err == nil {
		t.Fatal("injected failure did not fire")
	}
	st, err := s.Status(ctx)
	requireOK(t, err)
	if st.Receipts != 0 || st.Observations != 0 || st.Done != 0 {
		t.Fatal(st)
	}
	_, err = s.db.Exec("DROP TRIGGER fail")
	requireOK(t, err)
	requireOK(t, s.apply(ctx, j, nil))
	requireOK(t, s.ack(ctx, j))
}

func TestCompetingClaimers(t *testing.T) {
	p := filepath.Join(t.TempDir(), "race.sqlite")
	ctx := context.Background()
	workers := make([]*Store, 8)
	for i := range workers {
		s, err := Open(p)
		requireOK(t, err)
		workers[i] = s
		defer s.Close()
	}
	requireOK(t, workers[0].Enqueue(ctx, []Event{{"single", "s"}}))
	start := make(chan struct{})
	errs := make(chan error, len(workers))
	var wg sync.WaitGroup
	for _, s := range workers {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; _, err := s.Claim(ctx, time.Minute); errs <- err }()
	}
	close(start)
	wg.Wait()
	close(errs)
	winners := 0
	for err := range errs {
		if err == nil {
			winners++
		} else if !errors.Is(err, ErrEmpty) {
			t.Fatal(err)
		}
	}
	if winners != 1 {
		t.Fatalf("%d winners", winners)
	}
}

func TestLeaseBounds(t *testing.T) {
	s := fresh(t)
	for _, d := range []time.Duration{0, -time.Second, 25 * time.Hour} {
		if _, err := s.Claim(context.Background(), d); err == nil || errors.Is(err, ErrEmpty) {
			t.Fatal(d, err)
		}
	}
}

// The parent evidence runner kills this test process while production code is paused.
// The checkpoints cannot be activated through the shipped binary.
func TestCrashWorker(t *testing.T) {
	p := os.Getenv("RQ_TEST_DB")
	if p == "" {
		t.Skip("requires evidence runner")
	}
	s, err := Open(p)
	requireOK(t, err)
	defer s.Close()
	requireOK(t, s.processOne(context.Background(), 2*time.Second, func(stage string) {
		if stage == os.Getenv("RQ_TEST_STAGE") {
			fmt.Println("CHECKPOINT " + stage)
			var b [1]byte
			_, err := os.Stdin.Read(b[:])
			t.Fatalf("parent failed to kill worker: %v", err)
		}
	}))
}
