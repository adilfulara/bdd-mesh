package scenario

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestReportFormat(t *testing.T) {
	began := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r := Report{
		Scenario: "a1b2c3d4",
		Began:    began,
		Lines: []Line{
			{
				Kind:     kindWork,
				Name:     "parent",
				Status:   statusPassed,
				Started:  began,
				Duration: 42 * time.Millisecond,
			},
			{
				Kind:     kindWork,
				Name:     "broken",
				Status:   statusFailed,
				Started:  began.Add(50 * time.Millisecond),
				Duration: 1300 * time.Millisecond,
				Err:      errors.New("create failed:\n500"),
			},
			{
				Kind:    kindWork,
				Name:    "child",
				Status:  statusSkipped,
				Started: began.Add(60 * time.Millisecond),
				Cause:   "broken",
			},
			{
				Kind:     kindCheck,
				Name:     "parent is ready",
				Status:   statusPassed,
				Tries:    3,
				Started:  began.Add(1400 * time.Millisecond),
				Duration: 250 * time.Millisecond,
			},
			{
				Kind:     kindWork,
				Name:     "late",
				Status:   statusStopped,
				Started:  began.Add(1700 * time.Millisecond),
				Duration: 35 * time.Millisecond,
			},
			{
				Kind:     kindCheck,
				Name:     "cut",
				Status:   statusStopped,
				Tries:    2,
				Started:  began.Add(1750 * time.Millisecond),
				Duration: 1500 * time.Millisecond,
			},
			{
				Kind:     kindCleanup,
				Name:     "delete parent",
				Status:   statusPassed,
				Started:  began.Add(1800 * time.Millisecond),
				Duration: 12 * time.Millisecond,
			},
		},
	}
	want := "scenario a1b2c3d4\n" +
		"  ✓ work     parent           +0ms   42ms\n" +
		"  ✗ work     broken           +50ms  1.3s  create failed: 500\n" +
		"  ⊘ work     child            +60ms  skipped: \"broken\" failed\n" +
		"  ✓ check    parent is ready  +1.4s  250ms (3 tries)\n" +
		"  – work     late             +1.7s  35ms  stopped\n" +
		"  – check    cut              +1.8s  1.5s (2 tries)  stopped\n" +
		"  ✓ cleanup  delete parent    +1.8s  12ms"
	if got := r.String(); got != want {
		t.Fatalf("report:\n%s\nwant:\n%s", got, want)
	}
}

func TestReportStartOrder(t *testing.T) {
	sc := NewScenario(t.Context(), Options{})
	if err := sc.Go("parent", func(context.Context) error {
		sc.Cleanup("delete parent", func(context.Context) error { return nil })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := sc.Eventually(
		t.Context(),
		"parent is ready",
		func(context.Context, int) error { return nil },
		Every(time.Millisecond),
		Within(time.Second),
	); err != nil {
		t.Fatal(err)
	}
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}

	var got []string
	for _, l := range sc.Report().Lines {
		got = append(got, l.Kind+":"+l.Name+":"+l.Status)
	}
	want := []string{
		"work:parent:passed",
		"check:parent is ready:passed",
		"cleanup:delete parent:passed",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("lines = %v, want %v", got, want)
	}
}

func TestReportTruncatesPanicStack(t *testing.T) {
	r := Report{
		Scenario: "a1b2c3d4",
		Lines: []Line{{
			Kind:     kindWork,
			Name:     "bad",
			Status:   statusFailed,
			Duration: 5 * time.Millisecond,
			Err: errors.New(
				"scenario: work \"bad\" panicked: boom\ngoroutine 12 [running]:\nstack line",
			),
		}},
	}
	want := "scenario a1b2c3d4\n  ✗ work  bad  5ms  scenario: work \"bad\" panicked: boom"
	if got := r.String(); got != want {
		t.Fatalf("report:\n%s\nwant:\n%s", got, want)
	}
}

func TestReportKeepsErrorsJoinedAfterAPanic(t *testing.T) {
	err := errors.Join(
		&panicError{
			msg: "scenario: parallel call panicked: boom\ngoroutine 7 [running]:\nmain.f()",
		},
		errors.New("db down"),
	)
	if got, want := oneLine(err), "scenario: parallel call panicked: boom db down"; got != want {
		t.Fatalf("oneLine = %q, want %q", got, want)
	}
}
