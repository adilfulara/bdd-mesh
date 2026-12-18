package scenario

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newLoggedScenario(t *testing.T, opts Options) (*Scenario, *syncBuffer) {
	t.Helper()
	buf := &syncBuffer{}
	opts.Logger = slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return NewScenario(t.Context(), opts), buf
}

func logLines(out *syncBuffer, substr string) []string {
	var got []string
	for line := range strings.SplitSeq(out.String(), "\n") {
		if strings.Contains(line, substr) {
			got = append(got, line)
		}
	}
	return got
}

func TestNewScenarioDefaultsAndSuffix(t *testing.T) {
	var nilParent context.Context
	a := NewScenario(nilParent, Options{})
	defer func() { _ = a.Teardown(context.Background()) }()
	b := NewScenario(t.Context(), Options{})
	defer func() { _ = b.Teardown(context.Background()) }()

	if len(a.Suffix()) != 8 || a.Suffix() == b.Suffix() {
		t.Fatalf("suffixes = %q, %q; want distinct 8-char hex strings", a.Suffix(), b.Suffix())
	}
	if a.Logger() == nil {
		t.Fatal("Logger() = nil, want discard logger")
	}
	if _, hasDeadline := a.ctx.Deadline(); hasDeadline {
		t.Fatal("Timeout 0 must create a context without a deadline")
	}
}

func TestWorkUsesScenarioContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := NewScenario(t.Context(), Options{Timeout: 50 * time.Millisecond})
		defer func() { _ = sc.Teardown(context.Background()) }()

		stepCtx, cancelStep := context.WithCancel(t.Context())
		cancelStep()
		_ = stepCtx

		res, err := Go(sc, "w", func(ctx context.Context) (string, error) {
			time.Sleep(20 * time.Millisecond)
			if err := ctx.Err(); err != nil {
				return "", err
			}
			return "done", nil
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := res.Result(t.Context())
		if err != nil || got != "done" {
			t.Fatalf("got = %q, err = %v; want done, nil", got, err)
		}

		slow, err := Go(sc, "slow", func(ctx context.Context) (int, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := slow.Result(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("slow.Get = %v, want deadline exceeded from scenario Timeout", err)
		}
	})
}

func TestWaitWaitsForLateWorkAndJoinsFirstFailures(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	p1, err := Go(sc, "first", func(context.Context) (int, error) {
		return 0, errors.New("boom-1")
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.Go("child", func(ctx context.Context) error {
		_, err := p1.Result(ctx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := sc.Go("spawner", func(context.Context) error {
		return sc.Go("late", func(context.Context) error {
			return errors.New("boom-2")
		})
	}); err != nil {
		t.Fatal(err)
	}

	err = sc.Wait(t.Context())
	if err == nil {
		t.Fatal("Wait() = nil, want joined first failures")
	}
	msg := err.Error()
	if strings.Count(msg, "first: boom-1") != 1 || strings.Count(msg, "late: boom-2") != 1 {
		t.Fatalf("err = %q, want each first failure once", msg)
	}
	if strings.Contains(msg, "child") {
		t.Fatalf("err = %q must not include skipped work", msg)
	}
}

func TestWaitHonorsCallerContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := NewScenario(t.Context(), Options{})
		defer func() { _ = sc.Teardown(context.Background()) }()

		if err := sc.Go("slow", func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}); err != nil {
			t.Fatal(err)
		}

		waitCtx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if err := sc.Wait(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Wait() = %v, want deadline exceeded", err)
		}
	})
}

func TestWaitInsideWorkFailsAtOnce(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	if err := sc.Go("self", func(ctx context.Context) error {
		return sc.Wait(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	err := sc.Wait(t.Context())
	want := `work "self" cannot wait for all work: it would wait on itself`
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("Wait() = %v, want %q", err, want)
	}
}

func TestParallelRunsAllAndJoinsErrors(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	e1, e2 := errors.New("err-1"), errors.New("err-2")

	done := make(chan error, 1)
	go func() {
		done <- Parallel(
			t.Context(),
			func(context.Context) error {
				started <- struct{}{}
				<-release
				return e1
			},
			func(context.Context) error {
				started <- struct{}{}
				<-release
				return nil
			},
			func(context.Context) error {
				return e2
			},
		)
	}()

	<-started
	<-started
	close(release)
	err := <-done
	if !errors.Is(err, e1) || !errors.Is(err, e2) {
		t.Fatalf("Parallel() = %v, want both %v and %v", err, e1, e2)
	}
}

func TestPanicsBecomeErrorsWithStack(t *testing.T) {
	sc, out := newLoggedScenario(t, Options{})

	if err := sc.Go("bad-work", func(context.Context) error {
		panic("work-kaboom")
	}); err != nil {
		t.Fatal(err)
	}
	workErr := sc.Wait(t.Context())
	if workErr == nil || !strings.Contains(workErr.Error(), "work-kaboom") ||
		!strings.Contains(workErr.Error(), "goroutine") {
		t.Fatalf("work panic err = %v, want panic with stack", workErr)
	}

	parErr := Parallel(t.Context(), func(context.Context) error {
		panic("parallel-kaboom")
	})
	if parErr == nil || !strings.Contains(parErr.Error(), "parallel-kaboom") ||
		!strings.Contains(parErr.Error(), "goroutine") {
		t.Fatalf("Parallel panic err = %v, want panic with stack", parErr)
	}

	ranAfter := false
	sc.Cleanup("after", func(context.Context) error {
		ranAfter = true
		return nil
	})
	sc.Cleanup("bad-cleanup", func(context.Context) error {
		panic("cleanup-kaboom")
	})
	tdErr := sc.Teardown(t.Context())
	if !ranAfter {
		t.Fatal("Teardown stopped running cleanups after a panic")
	}
	if tdErr == nil || !strings.Contains(tdErr.Error(), "cleanup-kaboom") ||
		!strings.Contains(tdErr.Error(), "goroutine") {
		t.Fatalf("Teardown panic err = %v, want panic with stack", tdErr)
	}
	if len(logLines(out, "task failed")) != 1 || len(logLines(out, "cleanup failed")) != 1 {
		t.Fatalf("want task failed and cleanup failed in log:\n%s", out.String())
	}
}

func TestDeferOrderNoMergingAndLateCleanup(t *testing.T) {
	sc, out := newLoggedScenario(t, Options{})
	var order []string
	sc.Cleanup("same", func(context.Context) error {
		order = append(order, "first")
		return nil
	})
	sc.Cleanup("same", func(context.Context) error {
		order = append(order, "second")
		return nil
	})
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if want := []string{"second", "first"}; !slices.Equal(order, want) {
		t.Fatalf("cleanup order = %v, want %v", order, want)
	}

	lateRan := false
	sc.Cleanup("late-one", func(context.Context) error {
		lateRan = true
		return nil
	})
	if !lateRan {
		t.Fatal("late Defer did not run immediately in caller")
	}
	got := logLines(out, "late cleanup")
	if len(got) != 1 || !strings.Contains(got[0], "level=ERROR") {
		t.Fatalf("want one ERROR late cleanup log, got %q", got)
	}
}

func TestTeardownOrderAndOnce(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	var mu sync.Mutex
	var events []string
	record := func(e string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
	}

	workStarted := make(chan struct{})
	if err := sc.Go("w", func(ctx context.Context) error {
		close(workStarted)
		<-ctx.Done()
		sc.Cleanup("during-stop", func(context.Context) error {
			record("cleanup-during-stop")
			return nil
		})
		record("work-stopped")
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	<-workStarted

	inCleanup := make(chan struct{})
	allowCleanup := make(chan struct{})
	sc.Cleanup("first", func(context.Context) error {
		close(inCleanup)
		<-allowCleanup
		record("cleanup-first")
		return errors.New("clean-err")
	})

	var err1, err2 error
	done1 := make(chan struct{})
	done2 := make(chan struct{})
	started2 := make(chan struct{})
	go func() {
		defer close(done1)
		err1 = sc.Teardown(t.Context())
	}()
	<-inCleanup

	_, startErr := Go(sc, "new", func(context.Context) (int, error) { return 0, nil })
	if startErr == nil || startErr.Error() != "the scenario is ending" {
		t.Fatalf("Start during Teardown = %v, want 'the scenario is ending'", startErr)
	}

	go func() {
		defer close(done2)
		close(started2)
		err2 = sc.Teardown(t.Context())
	}()
	<-started2
	select {
	case <-done2:
		t.Fatal("second Teardown returned before first finished")
	default:
	}

	close(allowCleanup)
	<-done1
	<-done2

	if err1 == nil || !strings.Contains(err1.Error(), "clean-err") {
		t.Fatalf("first Teardown err = %v, want clean-err", err1)
	}
	if err2 != nil {
		t.Fatalf("second Teardown err = %v, want nil", err2)
	}
	want := []string{"work-stopped", "cleanup-during-stop", "cleanup-first"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestTeardownCleanupAndCallerTimeouts(t *testing.T) {
	t.Run("per-cleanup timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sc := NewScenario(t.Context(), Options{CleanupTimeout: 40 * time.Millisecond})
			sc.Cleanup("slow-clean", func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			})

			start := time.Now()
			err := sc.Teardown(t.Context())
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Teardown() = %v, want deadline exceeded", err)
			}
			if got := time.Since(start); got != 40*time.Millisecond {
				t.Fatalf("Teardown took %v, want CleanupTimeout 40ms", got)
			}
		})
	})

	t.Run("caller deadline holds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sc := NewScenario(t.Context(), Options{CleanupTimeout: time.Minute})
			sc.Cleanup("slow-clean", func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			})

			totalCtx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
			defer cancel()
			start := time.Now()
			err := sc.Teardown(totalCtx)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Teardown() = %v, want deadline exceeded", err)
			}
			if got := time.Since(start); got != 25*time.Millisecond {
				t.Fatalf("Teardown took %v, want caller limit 25ms", got)
			}
		})
	})
}

func TestStopAndKeep(t *testing.T) {
	sc, out := newLoggedScenario(t, Options{})
	started := make(chan struct{})
	if err := sc.Go("w", func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	<-started

	ran := false
	sc.Cleanup("first", func(context.Context) error { ran = true; return nil })
	sc.Cleanup("second", func(context.Context) error { ran = true; return nil })

	kept := sc.StopAndKeep(t.Context())
	if want := []string{"second", "first"}; !slices.Equal(kept, want) {
		t.Fatalf("kept = %v, want %v", kept, want)
	}
	if ran {
		t.Fatal("StopAndKeep ran a registered cleanup")
	}
	if err := sc.Teardown(t.Context()); err != nil || ran {
		t.Fatalf("Teardown after StopAndKeep: err = %v, ran = %v", err, ran)
	}
	if _, err := Go(sc, "after", func(context.Context) (int, error) { return 0, nil }); err == nil ||
		err.Error() != "the scenario is ending" {
		t.Fatalf("Start after StopAndKeep = %v, want 'the scenario is ending'", err)
	}

	lateRan := false
	sc.Cleanup("late", func(context.Context) error { lateRan = true; return nil })
	got := logLines(out, "late cleanup")
	if lateRan || len(got) != 1 || !strings.Contains(got[0], "level=ERROR") ||
		!strings.Contains(got[0], "kept=true") || !strings.Contains(got[0], "name=late") {
		t.Fatalf("late Defer after StopAndKeep: ran = %v, logs:\n%s", lateRan, out.String())
	}
}

func TestTeardownStopGraceLeavesNoEngineGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc, out := newLoggedScenario(t, Options{StopGrace: 50 * time.Millisecond})
		started := make(chan struct{})
		release := make(chan struct{})
		exited := make(chan struct{})
		defer func() {
			close(release)
			<-exited
		}()

		if err := sc.Go("stuck", func(context.Context) error {
			defer close(exited)
			close(started)
			<-release
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		<-started

		cleanRan := false
		sc.Cleanup("clean", func(context.Context) error {
			cleanRan = true
			return nil
		})

		start := time.Now()
		err := sc.Teardown(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Teardown() = %v, want deadline exceeded", err)
		}
		if got := time.Since(start); got != 50*time.Millisecond {
			t.Fatalf("Teardown took %v, want StopGrace 50ms", got)
		}
		if !cleanRan {
			t.Fatal("cleanup did not run after StopGrace")
		}
		if got := logLines(out, "work did not stop"); len(got) != 1 ||
			!strings.Contains(got[0], "level=ERROR") {
			t.Fatalf("want one ERROR work did not stop log, got %q", got)
		}
	})
}
