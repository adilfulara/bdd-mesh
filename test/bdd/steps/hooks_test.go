package steps

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func TestFailureSummary(t *testing.T) {
	began := time.Now()
	r := scenario.Report{Scenario: "a1b2c3d4", Began: began, Lines: []scenario.Line{
		{
			Kind: "check", Name: "check curl -> echo GET / wants 403", Status: "failed",
			Tries: 1, Duration: 2 * time.Minute,
			Started: began.Add(4400 * time.Millisecond), Err: errors.New("got HTTP 200"),
		},
	}}
	want := "scenario a1b2c3d4\n" +
		"  ✗ check  check curl -> echo GET / wants 403  +4.4s  2m0s (1 try)  got HTTP 200\n" +
		"rerun: make bdd FEATURE=features/no-route.feature"
	if got := failureSummary(r, "features/no-route.feature"); got != want {
		t.Fatalf("summary:\n%s\nwant:\n%s", got, want)
	}
}

func TestScenarioFailedLineHasNoRepeatedError(t *testing.T) {
	began := time.Now()
	failed := scenario.Report{Began: began, Lines: []scenario.Line{
		{Kind: "work", Name: "deploy echo", Status: "failed", Err: errors.New("boom")},
		{
			Kind:   "check",
			Name:   "check curl -> echo GET / wants 200",
			Status: "failed",
			Err:    errors.New("got 403"),
		},
		{Kind: "work", Name: "approve curl -> echo", Status: "skipped", Cause: "deploy echo"},
		{Kind: "cleanup", Name: "delete ns", Status: "failed", Err: errors.New("clean boom")},
	}}
	cleanupOnly := scenario.Report{Began: began, Lines: []scenario.Line{
		{Kind: "work", Name: "deploy echo", Status: "passed"},
		{Kind: "cleanup", Name: "delete ns", Status: "failed", Err: errors.New("clean boom")},
	}}
	cases := map[string]struct {
		report scenario.Report
		want   []string
		absent string
	}{
		"failed work and check": {failed, []string{"failed=2", "rerun="}, "err="},
		"cleanup only failure": {
			cleanupOnly, []string{`err="clean boom"`, "rerun="}, "failed=",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			log, buf := textLogger(slog.LevelInfo)
			attrs := failureAttrs(tc.report, errors.New("clean boom"), "features/x.feature")
			log.Error("scenario failed", attrs...)
			for _, want := range tc.want {
				if !strings.Contains(buf.String(), want) {
					t.Errorf("log %q misses %q", buf.String(), want)
				}
			}
			if strings.Contains(buf.String(), tc.absent) {
				t.Errorf("log %q has %q", buf.String(), tc.absent)
			}
		})
	}
}

// textLogger returns a stdlib text logger on a buffer, like the suite builds on stderr.
func textLogger(level slog.Level) (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: level})), &buf
}

func TestKeepOnFailRunsNothing(t *testing.T) {
	log, buf := textLogger(slog.LevelInfo)
	opts := scenario.Options{Timeout: time.Minute, CleanupTimeout: time.Second, Logger: log}
	sc := mesh.NewScenario(t.Context(), &mesh.Clusters{}, mesh.Options{Scenario: opts})
	ran := false
	for _, name := range []string{"delete namespace ns-server (cluster-1)", "revoke curl -> echo"} {
		sc.Cleanup(name, func(context.Context) error { ran = true; return nil })
	}
	if err := finishScenario(t.Context(), sc, true); err != nil {
		t.Fatal(err)
	}
	if ran {
		t.Error("a cleanup ran, want none when keeping")
	}
	for _, want := range []string{
		"level=INFO", `msg="cleanup skipped"`, `reason="BDD_KEEP_ON_FAIL=1"`,
		`kept="revoke curl -> echo, delete namespace ns-server (cluster-1)"`, "scenario=",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("log %q misses %q", buf.String(), want)
		}
	}
}

func TestFinishScenarioLogsTheCleanupSummaryAtDebug(t *testing.T) {
	log, buf := textLogger(slog.LevelDebug)
	opts := scenario.Options{Timeout: time.Minute, CleanupTimeout: time.Second, Logger: log}
	sc := mesh.NewScenario(t.Context(), &mesh.Clusters{}, mesh.Options{Scenario: opts})
	sc.Cleanup("one", func(context.Context) error { return nil })
	if err := finishScenario(t.Context(), sc, false); err != nil {
		t.Fatal(err)
	}
	if ran, failed := cleanupCounts(sc.Report()); ran != 1 || failed != 0 {
		t.Fatalf("cleanupCounts = (%d, %d), want (1, 0)", ran, failed)
	}
	for _, want := range []string{"level=DEBUG", "msg=cleanup ", "ran=1", "failed=0", "took="} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("log %q misses %q", buf.String(), want)
		}
	}
	info, infoBuf := textLogger(slog.LevelInfo)
	sc = mesh.NewScenario(
		t.Context(),
		&mesh.Clusters{},
		mesh.Options{
			Scenario: scenario.Options{
				Timeout:        time.Minute,
				CleanupTimeout: time.Second,
				Logger:         info,
			},
		},
	)
	if err := finishScenario(t.Context(), sc, false); err != nil {
		t.Fatal(err)
	}
	if infoBuf.Len() != 0 {
		t.Errorf("cleanup logs at INFO: %q", infoBuf.String())
	}
}

func TestAfterScenarioFailsOnTeardownError(t *testing.T) {
	log, buf := textLogger(slog.LevelInfo)
	opts := scenario.Options{Timeout: time.Minute, CleanupTimeout: time.Second, Logger: log}
	sc := mesh.NewScenario(t.Context(), &mesh.Clusters{}, mesh.Options{Scenario: opts})
	sc.Cleanup("broken-cleanup", func(context.Context) error {
		return errors.New("delete failed")
	})

	summary, hasSummary, err := afterScenario(t.Context(), sc, "features/x.feature", nil, false)
	if err == nil || !hasSummary {
		t.Fatalf("hasSummary = %v, err = %v; want summary and teardown error", hasSummary, err)
	}
	if !strings.Contains(summary, "broken-cleanup") {
		t.Errorf("summary lacks cleanup line:\n%s", summary)
	}
	out := buf.String()
	for _, want := range []string{
		`msg="scenario failed"`,
		`err="broken-cleanup: delete failed"`,
		`msg="scenario ended"`,
		"status=failed",
		"cleanup_ran=1",
		"cleanup_failed=1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
}
