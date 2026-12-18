package retry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestPollChecksContextBeforeFirstTry(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	called := false
	tries, stopped, err := Poll(
		ctx, ctx, Config{Every: time.Millisecond, Within: time.Second},
		func(int) error {
			called = true
			return nil
		},
	)
	if called || tries != 0 || !stopped || !errors.Is(err, context.Canceled) {
		t.Fatalf(
			"called = %v, tries = %d, stopped = %v, err = %v; want 0 tries, stopped, canceled",
			called, tries, stopped, err,
		)
	}
}

func TestGiveUpSaysHowTheResultChanged(t *testing.T) {
	no, denied := errors.New("got HTTP 000"), errors.New("got HTTP 403")
	cases := []struct {
		name   string
		errs   []error
		tries  int
		cutErr error
		want   string
	}{
		{
			name:  "one error",
			errs:  []error{denied, denied},
			tries: 2,
			want:  "gave up after 1s, 2 tries: got HTTP 403",
		},
		{
			name:   "cut short",
			errs:   []error{denied, denied},
			tries:  3,
			cutErr: context.DeadlineExceeded,
			want:   "gave up after 1s, 3 tries (the last one was cut short): got HTTP 403",
		},
		{
			name:  "two runs",
			errs:  []error{no, no, denied},
			tries: 3,
			want:  "gave up after 1s, 3 tries: 2x got HTTP 000, then 1x got HTTP 403",
		},
		{
			name:  "runs past the limit",
			errs:  []error{denied, no, denied, no},
			tries: 4,
			want: "gave up after 1s, 4 tries: 1 earlier try not shown, then " +
				"1x got HTTP 000, then 1x got HTTP 403, then 1x got HTTP 000",
		},
		{
			name:  "multiple hidden tries",
			errs:  []error{denied, denied, no, denied, no},
			tries: 5,
			want: "gave up after 1s, 5 tries: 2 earlier tries not shown, then " +
				"1x got HTTP 000, then 1x got HTTP 403, then 1x got HTTP 000",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var h history
			for _, err := range c.errs {
				h.add(err)
			}
			stopped, err := giveUp(t.Context(), Config{Within: time.Second}, c.tries, c.cutErr, h)
			if stopped {
				t.Fatal("stopped = true, want false for Within timeout")
			}
			if err.Error() != c.want {
				t.Fatalf("got  %q\nwant %q", err, c.want)
			}
			if !errors.Is(err, c.errs[len(c.errs)-1]) {
				t.Fatalf("error does not wrap the last error: %v", err)
			}
		})
	}
}

func TestPollCountsCutShortTry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pollCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		denied := errors.New("got HTTP 403")
		tries, stopped, err := Poll(
			t.Context(),
			pollCtx,
			Config{Every: 20 * time.Millisecond, Within: 50 * time.Millisecond},
			func(n int) error {
				if n == 3 {
					<-pollCtx.Done()
					return pollCtx.Err()
				}
				return denied
			},
		)
		want := "gave up after 50ms, 3 tries (the last one was cut short): got HTTP 403"
		if tries != 3 || stopped || !errors.Is(err, denied) || err.Error() != want {
			t.Fatalf(
				"tries = %d, stopped = %v, err = %v; want 3, false, %q",
				tries,
				stopped,
				err,
				want,
			)
		}
	})
}

func TestPollOnlyTryCutShortKeepsErrorText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pollCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		tries, stopped, err := Poll(
			t.Context(),
			pollCtx,
			Config{Every: 20 * time.Millisecond, Within: 50 * time.Millisecond},
			func(int) error {
				<-pollCtx.Done()
				return fmt.Errorf("curl GET /: %w", pollCtx.Err())
			},
		)
		want := "gave up after 50ms, 1 try (the last one was cut short): " +
			"curl GET /: context deadline exceeded"
		if tries != 1 || stopped || err == nil || err.Error() != want {
			t.Fatalf(
				"tries = %d, stopped = %v, err = %v; want 1, false, %q",
				tries,
				stopped,
				err,
				want,
			)
		}
	})
}

func TestPollUnwrapsOnlyTopLevelStopError(t *testing.T) {
	root := errors.New("fatal")
	_, stopped, err := Poll(
		t.Context(), t.Context(), Config{Every: time.Millisecond, Within: time.Second},
		func(int) error { return StopError{Err: root} },
	)
	if stopped || err != root {
		t.Fatalf("top-level: stopped = %v, err = %v; want false, %v", stopped, err, root)
	}

	wrapped := fmt.Errorf("outer: %w", StopError{Err: root})
	_, stopped, err = Poll(
		t.Context(), t.Context(), Config{Every: time.Millisecond, Within: time.Second},
		func(int) error { return wrapped },
	)
	if stopped || err != wrapped || err.Error() != "outer: fatal" {
		t.Fatalf("wrapped: stopped = %v, err = %v; want false, %q", stopped, err, "outer: fatal")
	}
}

func TestPollLogsPassedStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		tries, stopped, err := Poll(
			t.Context(),
			t.Context(),
			Config{Every: 10 * time.Millisecond, Within: time.Second, Logger: log},
			func(n int) error {
				if n == 1 {
					return errors.New("not yet")
				}
				return nil
			},
		)
		if tries != 2 || stopped || err != nil {
			t.Fatalf("tries = %d, stopped = %v, err = %v; want 2, false, nil", tries, stopped, err)
		}
		if !strings.Contains(buf.String(), `msg="poll try" try=2 status=passed`) {
			t.Fatalf("log lacks status=passed:\n%s", buf.String())
		}
	})
}

func TestPollCountsTryThatTimedOutOnItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pollCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		tryTimeout := fmt.Errorf("exec: %w", context.DeadlineExceeded)
		tries, stopped, err := Poll(
			t.Context(),
			pollCtx,
			Config{Every: 20 * time.Millisecond, Within: 50 * time.Millisecond},
			func(n int) error {
				if n == 3 {
					<-pollCtx.Done()
					return pollCtx.Err()
				}
				return tryTimeout
			},
		)
		want := "gave up after 50ms, 3 tries (the last one was cut short): " +
			"exec: context deadline exceeded"
		if tries != 3 || stopped || err == nil || err.Error() != want {
			t.Fatalf(
				"tries = %d, stopped = %v, err = %v; want 3, false, %q",
				tries,
				stopped,
				err,
				want,
			)
		}
	})
}
