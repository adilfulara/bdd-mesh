package scenario

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestEventuallyRetriesAndLogsPassed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc, out := newLoggedScenario(t, Options{})
		defer func() { _ = sc.Teardown(context.Background()) }()

		var seen []int
		err := sc.Eventually(
			t.Context(),
			"ready",
			func(_ context.Context, try int) error {
				seen = append(seen, try)
				if try < 3 {
					return errors.New("not ready")
				}
				return nil
			},
			Every(10*time.Millisecond),
			Within(time.Second),
		)
		if err != nil {
			t.Fatal(err)
		}
		if want := []int{1, 2, 3}; !slices.Equal(seen, want) {
			t.Fatalf("tries = %v, want %v", seen, want)
		}
		got := logLines(out, "check passed")
		if len(got) != 1 || !strings.Contains(got[0], "level=INFO") ||
			!strings.Contains(got[0], "task=ready") || !strings.Contains(got[0], "tries=3") {
			t.Fatalf("want one INFO check passed tries=3, got %q", got)
		}
		if extra := logLines(out, "poll try"); len(extra) != 0 {
			t.Fatalf("Eventually must not log generic poll try lines: %q", extra)
		}
	})
}

func TestEventuallyCutShortCountsTry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc, out := newLoggedScenario(t, Options{})
		defer func() { _ = sc.Teardown(context.Background()) }()

		err := sc.Eventually(
			t.Context(),
			"ready",
			func(ctx context.Context, try int) error {
				if try < 3 {
					return errors.New("not ready")
				}
				<-ctx.Done()
				return ctx.Err()
			},
			Every(100*time.Millisecond),
			Within(250*time.Millisecond),
		)
		want := "gave up after 250ms, 3 tries (the last one was cut short): not ready"
		if err == nil || err.Error() != want {
			t.Fatalf("err = %v, want %q", err, want)
		}
		got := logLines(out, "check failed")
		if len(got) != 1 || !strings.Contains(got[0], "tries=3") {
			t.Fatalf("want one ERROR check failed with tries=3, got %q", got)
		}
		if l := sc.Report().Lines[0]; l.Status != statusFailed || l.Tries != 3 {
			t.Fatalf("report line = %+v, want failed with 3 tries", l)
		}
	})
}

func TestEventuallyStopPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc, out := newLoggedScenario(t, Options{})
		defer func() { _ = sc.Teardown(context.Background()) }()

		bad := errors.New("bad input")
		calls := 0
		err := sc.Eventually(
			t.Context(),
			"check",
			func(context.Context, int) error {
				calls++
				return StopPolling(bad)
			},
			Every(10*time.Millisecond),
			Within(time.Second),
		)
		if !errors.Is(err, bad) || calls != 1 {
			t.Fatalf("err = %v, calls = %d; want bad input after 1 try", err, calls)
		}
		if got := logLines(out, "check failed"); len(got) != 1 ||
			!strings.Contains(got[0], "tries=1") {
			t.Fatalf("want one check failed tries=1, got %q", got)
		}
	})
}

func TestStopPollingIdempotentAndWrapped(t *testing.T) {
	bad := errors.New("bad input")
	once := StopPolling(bad)
	if again := StopPolling(once); again != once {
		t.Fatalf("StopPolling not idempotent: %v != %v", again, once)
	}

	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	wrapped := fmt.Errorf("validate: %w", StopPolling(bad))
	err := sc.Eventually(
		t.Context(),
		"check",
		func(context.Context, int) error {
			sc.cancel() // StopPolling must still classify as failed, never stopped
			return wrapped
		},
		Every(10*time.Millisecond),
		Within(time.Second),
	)
	if err == nil || err.Error() != "validate: bad input" || !errors.Is(err, bad) {
		t.Fatalf("err = %v, want 'validate: bad input'", err)
	}
	if l := sc.Report().Lines[0]; l.Status != statusFailed {
		t.Fatalf("status = %q, want failed", l.Status)
	}
}

func TestEventuallyStopsOnStepOrScenarioContext(t *testing.T) {
	t.Run("step context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sc, out := newLoggedScenario(t, Options{Timeout: time.Hour})
			defer func() { _ = sc.Teardown(context.Background()) }()

			stepCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			err := sc.Eventually(
				stepCtx,
				"c",
				func(ctx context.Context, _ int) error {
					<-ctx.Done()
					return ctx.Err()
				},
				Every(10*time.Millisecond),
				Within(time.Minute),
			)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("err = %v, want deadline exceeded", err)
			}
			if l := sc.Report().Lines[0]; l.Status != statusStopped {
				t.Fatalf("status = %q, want stopped", l.Status)
			}
			if len(logLines(out, "check stopped")) != 1 || len(logLines(out, "check failed")) != 0 {
				t.Fatalf("want check stopped and no check failed:\n%s", out.String())
			}
		})
	})

	t.Run("scenario context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sc, out := newLoggedScenario(t, Options{Timeout: 50 * time.Millisecond})
			defer func() { _ = sc.Teardown(context.Background()) }()

			err := sc.Eventually(
				t.Context(),
				"c",
				func(ctx context.Context, _ int) error {
					<-ctx.Done()
					return ctx.Err()
				},
				Every(10*time.Millisecond),
				Within(time.Minute),
			)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("err = %v, want deadline exceeded", err)
			}
			if l := sc.Report().Lines[0]; l.Status != statusStopped {
				t.Fatalf("status = %q, want stopped", l.Status)
			}
			if len(logLines(out, "check stopped")) != 1 || len(logLines(out, "check failed")) != 0 {
				t.Fatalf("want check stopped and no check failed:\n%s", out.String())
			}
		})
	})
}

func TestEventuallyDefaultsAndBadOptions(t *testing.T) {
	cfg, err := buildPollConfig("c", nil)
	if err != nil || cfg.Every != 2*time.Second || cfg.Within != 2*time.Minute {
		t.Fatalf("defaults = %+v, err = %v; want Every 2s, Within 2m", cfg, err)
	}

	sc := NewScenario(t.Context(), Options{})
	defer func() { _ = sc.Teardown(context.Background()) }()

	noop := func(context.Context, int) error { return nil }
	for name, err := range map[string]error{
		"empty name": sc.Eventually(t.Context(), "", noop),
		"nil fn":     sc.Eventually(t.Context(), "c", nil),
		"zero every": sc.Eventually(t.Context(), "c", noop, Every(0)),
		"neg within": sc.Eventually(t.Context(), "c", noop, Within(-time.Second)),
	} {
		if err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}
