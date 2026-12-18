package scenario

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type sampleRecord struct {
	ID string
}

func TestNamesAreUnique(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	_, err := Go(sc, "parent", func(context.Context) (int, error) { return 1, nil })
	if err != nil {
		t.Fatal(err)
	}
	want := `"parent" is already started by an earlier step`
	if _, err := Go(sc, "parent", func(context.Context) (int, error) {
		return 2, nil
	}); err == nil || err.Error() != want {
		t.Fatalf("Start duplicate = %v, want %q", err, want)
	}
	if err := sc.Go("parent", func(context.Context) error { return nil }); err == nil ||
		err.Error() != want {
		t.Fatalf("Go duplicate = %v, want %q", err, want)
	}
}

func TestStartOnce(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	var runs atomic.Int32
	r1, err := GoOnce(sc, "shared", func(context.Context) (string, error) {
		runs.Add(1)
		return "v1", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := GoOnce(sc, "shared", func(context.Context) (string, error) {
		runs.Add(1)
		return "v2", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if r1 != r2 {
		t.Fatal("GoOnce returned a different Result on the second call")
	}
	val, err := r2.Result(t.Context())
	if err != nil || val != "v1" || runs.Load() != 1 {
		t.Fatalf("val = %q, err = %v, runs = %d; want v1, nil, 1", val, err, runs.Load())
	}
	if _, err := GoOnce(sc, "shared", func(context.Context) (int, error) {
		return 0, nil
	}); err == nil || err.Error() != `"shared" holds string, not int` {
		t.Fatalf("GoOnce wrong type = %v, want type mismatch", err)
	}
}

func TestStartOnceDuringTeardown(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	r1, err := GoOnce(sc, "existing", func(context.Context) (int, error) { return 7, nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}

	r2, err := GoOnce(sc, "existing", func(context.Context) (int, error) { return 9, nil })
	if err != nil || r2 != r1 {
		t.Fatalf("GoOnce existing after Teardown = %v, %v; want same Result", r2, err)
	}
	if _, err := GoOnce(sc, "fresh", func(context.Context) (int, error) {
		return 1, nil
	}); err == nil || err.Error() != "the scenario is ending" {
		t.Fatalf("GoOnce new after Teardown = %v, want 'the scenario is ending'", err)
	}
}

func TestFindMissingAndWrongType(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	_, err := Find[sampleRecord](sc, "parent")
	if !errors.Is(err, ErrNotFound) || err.Error() != `no earlier step started "parent"` {
		t.Fatalf("Find missing = %v, want ErrNotFound with exact text", err)
	}

	if _, err := Go(sc, "parent", func(context.Context) (sampleRecord, error) {
		return sampleRecord{ID: "1"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	_, err = Find[string](sc, "parent")
	want := `"parent" holds scenario.sampleRecord, not string`
	if err == nil || err.Error() != want || errors.Is(err, ErrNotFound) {
		t.Fatalf("Find wrong type = %v, want plain %q", err, want)
	}

	if err := sc.Go("bg", func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	_, err = Find[string](sc, "bg")
	if err == nil || err.Error() != `"bg" produces no value` {
		t.Fatalf("Find on Go work = %v, want '\"bg\" produces no value'", err)
	}
}

func TestWaitCircleFailsAtOnce(t *testing.T) {
	t.Run("self", func(t *testing.T) {
		sc := NewScenario(t.Context(), Options{})
		defer func() { _ = sc.Teardown(context.Background()) }()

		var self *Task[int]
		ready := make(chan struct{})
		var err error
		self, err = Go(sc, "a", func(ctx context.Context) (int, error) {
			<-ready
			return self.Result(ctx)
		})
		if err != nil {
			t.Fatal(err)
		}
		close(ready)
		waitErr := sc.Wait(t.Context())
		want := `"a" waits on itself: a -> a`
		if waitErr == nil || !strings.Contains(waitErr.Error(), want) {
			t.Fatalf("err = %v, want %q", waitErr, want)
		}
	})

	t.Run("two-hop", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sc := NewScenario(t.Context(), Options{})
			defer func() { _ = sc.Teardown(context.Background()) }()

			var resA, resB *Task[int]
			ready := make(chan struct{})
			aWaiting := make(chan struct{})
			allowB := make(chan struct{})
			var err error
			resA, err = Go(sc, "a", func(ctx context.Context) (int, error) {
				<-ready
				close(aWaiting)
				return resB.Result(ctx)
			})
			if err != nil {
				t.Fatal(err)
			}
			resB, err = Go(sc, "b", func(ctx context.Context) (int, error) {
				<-allowB
				return resA.Result(ctx)
			})
			if err != nil {
				t.Fatal(err)
			}
			close(ready)
			<-aWaiting
			synctest.Wait() // a is blocked on resB.Get before b calls resA.Get
			close(allowB)
			waitErr := sc.Wait(t.Context())
			want := `"b" waits on itself: b -> a -> b`
			if waitErr == nil || !strings.Contains(waitErr.Error(), want) {
				t.Fatalf("err = %v, want %q", waitErr, want)
			}
		})
	})
}

func TestSkippedNamesFirstCause(t *testing.T) {
	sc, out := newLoggedScenario(t, Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	rootErr := errors.New("db down")
	parent, err := Go(sc, "parent", func(context.Context) (string, error) {
		return "", rootErr
	})
	if err != nil {
		t.Fatal(err)
	}
	child, err := Go(sc, "child", func(ctx context.Context) (string, error) {
		v, err := parent.Result(ctx)
		if err != nil {
			return "", fmt.Errorf("child step: %w", err)
		}
		return v, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var grandErr error
	if err := sc.Go("grandchild", func(ctx context.Context) error {
		_, grandErr = child.Result(ctx)
		return grandErr
	}); err != nil {
		t.Fatal(err)
	}

	_ = sc.Wait(t.Context())
	wantSkip := `skipped: "parent" failed: db down`
	if grandErr == nil || grandErr.Error() != wantSkip {
		t.Fatalf("grandchild Get err = %v, want %q", grandErr, wantSkip)
	}
	lines := map[string]Line{}
	for _, l := range sc.Report().Lines {
		lines[l.Name] = l
	}
	if lines["child"].Status != statusSkipped || lines["child"].Cause != "parent" {
		t.Fatalf("child line = %+v, want skipped by parent", lines["child"])
	}
	if lines["grandchild"].Status != statusSkipped || lines["grandchild"].Cause != "parent" {
		t.Fatalf("grandchild line = %+v, want skipped by parent", lines["grandchild"])
	}
	if got := logLines(out, "task failed"); len(got) != 1 ||
		!strings.Contains(got[0], "task=parent") {
		t.Fatalf("want task failed only for parent, got %q", got)
	}
}

func TestStoppedWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc, out := newLoggedScenario(t, Options{Timeout: 30 * time.Millisecond})
		defer func() { _ = sc.Teardown(context.Background()) }()

		started := make(chan struct{})
		running, err := Go(sc, "running", func(ctx context.Context) (int, error) {
			close(started)
			<-ctx.Done()
			return 0, errors.New("request aborted")
		})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		time.Sleep(30 * time.Millisecond)
		synctest.Wait()

		ranBefore := false
		neverStarted, err := Go(sc, "after-timeout", func(context.Context) (int, error) {
			ranBefore = true
			return 1, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = sc.Wait(t.Context())

		if ranBefore {
			t.Fatal("work started after timeout must not run its body")
		}
		if _, err := running.Result(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("running.Get = %v, want deadline exceeded", err)
		}
		if _, err := neverStarted.Result(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("neverStarted.Get = %v, want deadline exceeded", err)
		}
		for _, l := range sc.Report().Lines {
			if l.Status != statusStopped {
				t.Errorf("%s status = %q, want stopped", l.Name, l.Status)
			}
		}
		if got := logLines(out, "task failed"); len(got) != 0 {
			t.Fatalf("stopped work must not log task failed: %q", got)
		}
	})
}

func TestGetReturnsWhenScenarioEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := NewScenario(t.Context(), Options{Timeout: 30 * time.Millisecond})
		defer func() { _ = sc.Teardown(context.Background()) }()

		release := make(chan struct{})
		exited := make(chan struct{})
		defer func() {
			close(release)
			<-exited
		}()

		res, err := Go(sc, "stuck", func(context.Context) (int, error) {
			defer close(exited)
			<-release
			return 1, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		// Pass context.Background (unrelated to scenario ctx): Get must still return on Timeout.
		if _, err := res.Result(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Get() = %v, want deadline exceeded from scenario context", err)
		}
	})
}

func TestMixedSkipAndErrorFails(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	p1, err := Go(sc, "p1", func(context.Context) (int, error) {
		return 0, errors.New("p1-err")
	})
	if err != nil {
		t.Fatal(err)
	}
	p2, err := Go(sc, "p2", func(context.Context) (int, error) {
		return 0, errors.New("p2-err")
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.Go("both-skips", func(ctx context.Context) error {
		_, e1 := p1.Result(ctx)
		_, e2 := p2.Result(ctx)
		return errors.Join(e1, e2)
	}); err != nil {
		t.Fatal(err)
	}
	if err := sc.Go("mixed", func(ctx context.Context) error {
		_, e1 := p1.Result(ctx)
		return errors.Join(e1, errors.New("own-err"))
	}); err != nil {
		t.Fatal(err)
	}

	_ = sc.Wait(t.Context())
	lines := map[string]Line{}
	for _, l := range sc.Report().Lines {
		lines[l.Name] = l
	}
	if lines["both-skips"].Status != statusSkipped || lines["both-skips"].Cause != "p1" {
		t.Fatalf("both-skips = %+v, want skipped with cause p1", lines["both-skips"])
	}
	if lines["mixed"].Status != statusFailed || lines["mixed"].Err == nil ||
		!strings.Contains(lines["mixed"].Err.Error(), "own-err") {
		t.Fatalf("mixed = %+v, want failed with own-err", lines["mixed"])
	}
}

func TestWorkOrderPanicBeatsSkipAndSkipBeatsStopped(t *testing.T) {
	t.Run("panic inside Parallel beats scenario end", func(t *testing.T) {
		sc := NewScenario(t.Context(), Options{})
		defer func() { _ = sc.Teardown(context.Background()) }()

		if err := sc.Go("w", func(ctx context.Context) error {
			return Parallel(ctx, func(context.Context) error {
				sc.cancel()
				panic("inner-boom")
			})
		}); err != nil {
			t.Fatal(err)
		}
		err := sc.Wait(t.Context())
		if err == nil || !strings.Contains(err.Error(), "inner-boom") {
			t.Fatalf("Wait() = %v, want inner-boom", err)
		}
		if l := sc.Report().Lines[0]; l.Status != statusFailed {
			t.Fatalf("status = %q, want failed", l.Status)
		}
	})

	t.Run("skip beats stopped", func(t *testing.T) {
		sc := NewScenario(t.Context(), Options{})
		defer func() { _ = sc.Teardown(context.Background()) }()

		p, err := Go(sc, "p", func(context.Context) (int, error) {
			return 0, errors.New("root")
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := sc.Go("child", func(ctx context.Context) error {
			_, err := p.Result(ctx)
			sc.cancel()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		_ = sc.Wait(t.Context())
		var childLine Line
		for _, l := range sc.Report().Lines {
			if l.Name == "child" {
				childLine = l
			}
		}
		if childLine.Status != statusSkipped || childLine.Cause != "p" {
			t.Fatalf("child = %+v, want skipped by p", childLine)
		}
	})
}

func TestGoexitInsideWorkAndParallelFails(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	if err := sc.Go("direct", func(context.Context) error {
		runtime.Goexit()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := sc.Go("via-parallel", func(ctx context.Context) error {
		return Parallel(ctx, func(context.Context) error {
			runtime.Goexit()
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}

	err := sc.Wait(t.Context())
	if err == nil ||
		!strings.Contains(err.Error(), `scenario: work "direct" exited without returning`) ||
		!strings.Contains(err.Error(), "scenario: parallel call exited without returning") {
		t.Fatalf("Wait() = %v, want both Goexit errors", err)
	}
	for _, l := range sc.Report().Lines {
		if l.Status != statusFailed {
			t.Errorf("%s status = %q, want failed (never running)", l.Name, l.Status)
		}
	}
}

func TestWorkAfterPanickedWorkIsSkipped(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	parent, err := Go(sc, "parent", func(context.Context) (int, error) { panic("boom") })
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.Go("child", func(ctx context.Context) error {
		_, err := parent.Result(ctx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	_ = sc.Wait(t.Context())
	for _, l := range sc.Report().Lines {
		if l.Name == "child" && (l.Status != statusSkipped || l.Cause != "parent") {
			t.Fatalf("child line = %+v, want skipped by parent", l)
		}
	}
}
