package steps

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

const keepOnFailEnv = "BDD_KEEP_ON_FAIL"

// registerHooks gives each scenario its own mesh.Scenario. After a failed scenario it logs a
// failure summary once and attaches it to the cucumber report. The After hook only triggers
// the cleanups that the steps registered. Set BDD_KEEP_ON_FAIL=1 to keep what a failed
// scenario created.
func registerHooks(
	sc *godog.ScenarioContext,
	clusters *mesh.Clusters,
	cfg Config,
	log *slog.Logger,
) {
	t := cfg.Timeouts
	sc.Before(func(ctx context.Context, s *godog.Scenario) (context.Context, error) {
		opts := scenario.Options{Timeout: t.Scenario, CleanupTimeout: t.Cleanup, Logger: log}
		msc := mesh.NewScenario(ctx, clusters, mesh.Options{
			Scenario: opts,
			RunID:    cfg.RunID,
			Gateway:  cfg.Gateway,
			Vars:     cfg.Vars,
		})
		msc.Logger().InfoContext(ctx, "scenario started", "name", s.Name, "feature", s.Uri)
		return mesh.WithScenario(ctx, msc), nil
	})
	sc.After(func(ctx context.Context, s *godog.Scenario, scErr error) (context.Context, error) {
		msc := mesh.ScenarioFrom(ctx)
		if msc == nil {
			return ctx, nil
		}
		keep := scErr != nil && os.Getenv(keepOnFailEnv) == "1"
		summary, hasSummary, err := afterScenario(ctx, msc, s.Uri, scErr, keep)
		if hasSummary {
			ctx = godog.Attach(ctx, godog.Attachment{
				Body:      []byte(summary),
				FileName:  "failure-summary.txt",
				MediaType: "text/plain",
			})
		}
		return ctx, err
	})
}

// afterScenario stops the scenario first, then snapshots the report and logs scenario failed
// (if scErr or teardown failed) and scenario ended.
func afterScenario(
	ctx context.Context,
	msc *mesh.Scenario,
	featureURI string,
	scErr error,
	keep bool,
) (summary string, hasSummary bool, teardownErr error) {
	teardownErr = finishScenario(ctx, msc, keep)
	report := msc.Report()
	failErr := errors.Join(scErr, teardownErr)
	status := "passed"
	if failErr != nil {
		status = "failed"
		summary = failureSummary(report, featureURI)
		hasSummary = true
		msc.Logger().
			ErrorContext(ctx, "scenario failed", failureAttrs(report, failErr, featureURI)...)
	}
	ran, failed := cleanupCounts(report)
	msc.Logger().InfoContext(ctx, "scenario ended",
		"status", status,
		"took", time.Since(report.Began).Round(time.Millisecond),
		"cleanup_ran", ran, "cleanup_failed", failed)
	return summary, hasSummary, teardownErr
}

// finishScenario stops the scenario and runs its cleanups (or keeps them) using a non-canceled
// context. Each cleanup gets its own CleanupTimeout from scenario.Options.
func finishScenario(ctx context.Context, msc *mesh.Scenario, keep bool) error {
	cleanCtx := context.WithoutCancel(ctx)
	if keep {
		kept := msc.StopAndKeep(cleanCtx)
		msc.Logger().InfoContext(ctx, "cleanup skipped",
			"reason", keepOnFailEnv+"=1", "kept", strings.Join(kept, ", "))
		return nil
	}
	return msc.Teardown(cleanCtx)
}

func cleanupCounts(r scenario.Report) (ran, failed int) {
	for _, l := range r.Lines {
		if l.Kind != "cleanup" {
			continue
		}
		ran++
		if l.Status == "failed" {
			failed++
		}
	}
	return ran, failed
}

// failureAttrs are the attributes of the "scenario failed" line. Failed work and checks have
// logged their own errors, so the line counts them. When no work or check failed (for example
// a step error or a cleanup failure), the line carries the error.
func failureAttrs(r scenario.Report, failErr error, featureURI string) []any {
	failed := 0
	for _, l := range r.Lines {
		if (l.Kind == "work" || l.Kind == "check") && l.Status == "failed" {
			failed++
		}
	}
	if failed == 0 && failErr != nil {
		return []any{"err", failErr, "rerun", rerunCommand(featureURI)}
	}
	return []any{"failed", failed, "rerun", rerunCommand(featureURI)}
}

// failureSummary is the report of a failed scenario and the command that runs only that
// scenario's feature file again.
func failureSummary(r scenario.Report, featureURI string) string {
	return r.String() + "\nrerun: " + rerunCommand(featureURI)
}

// rerunCommand runs only the given feature file again.
func rerunCommand(featureURI string) string { return "make bdd FEATURE=" + featureURI }
