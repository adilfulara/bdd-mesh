package steps

import (
	"context"
	"fmt"
	"strconv"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func registerResponseSteps(sc *godog.ScenarioContext, t Timeouts) {
	sc.Then(
		`^the responses are eventually:$`,
		func(ctx context.Context, tbl *godog.Table) (context.Context, error) {
			return responsesEventually(ctx, tbl, t)
		},
	)
}

type checkSpec struct {
	from   *scenario.Task[mesh.Workload]
	to     *scenario.Task[mesh.Workload]
	path   string
	status string
	code   int
	noResp bool
}

func (s checkSpec) request(ctx context.Context, t Timeouts) (mesh.Request, error) {
	from, err := s.from.Result(ctx)
	if err != nil {
		return mesh.Request{}, err
	}
	to, err := s.to.Result(ctx)
	if err != nil {
		return mesh.Request{}, err
	}
	req := mesh.From(from).GET(to, s.path).Timeout(t.Call)
	if s.noResp {
		return req.ExpectNoResponse(), nil
	}
	return req.Expect(s.code), nil
}

// responsesEventually validates every row before waiting for setup, then runs all checks in
// parallel.
func responsesEventually(
	ctx context.Context,
	tbl *godog.Table,
	t Timeouts,
) (context.Context, error) {
	msc := mesh.ScenarioFrom(ctx)
	rows, err := tableRows(msc, tbl, "from", "to", "path", "status")
	if err != nil {
		return ctx, err
	}
	specs := make([]checkSpec, 0, len(rows))
	for _, r := range rows {
		spec, err := parseCheckRow(msc, r)
		if err != nil {
			return ctx, err
		}
		specs = append(specs, spec)
	}
	if err := msc.Wait(ctx); err != nil {
		return ctx, err
	}
	fns := make([]func(context.Context) error, 0, len(specs))
	for _, spec := range specs {
		req, err := spec.request(ctx, t)
		if err != nil {
			return ctx, err
		}
		msc.Logger().Debug("check registered", "task", req.Name(), "want", spec.status)
		fns = append(fns, func(ctx context.Context) error {
			return mesh.Check(
				ctx, msc, req,
				scenario.Every(t.CheckEvery), scenario.Within(t.Check),
			)
		})
	}
	return ctx, scenario.Parallel(ctx, fns...)
}

// parseCheckRow finds both workloads and parses the status before waiting on background work.
func parseCheckRow(msc *mesh.Scenario, row map[string]string) (checkSpec, error) {
	fromRes, err := mesh.Find(msc, row["from"])
	if err != nil {
		return checkSpec{}, err
	}
	toRes, err := mesh.Find(msc, row["to"])
	if err != nil {
		return checkSpec{}, err
	}
	spec := checkSpec{
		from:   fromRes,
		to:     toRes,
		path:   row["path"],
		status: row["status"],
	}
	if row["status"] == "000" {
		spec.noResp = true
		return spec, nil
	}
	code, err := strconv.Atoi(row["status"])
	if err != nil {
		return checkSpec{}, fmt.Errorf(
			"status %q: want an HTTP status or 000: %w",
			row["status"],
			err,
		)
	}
	spec.code = code
	return spec, nil
}

// requestFor builds the request for one table row using the workloads deployed in scenario.
func requestFor(
	ctx context.Context,
	msc *mesh.Scenario,
	row map[string]string,
	t Timeouts,
) (mesh.Request, error) {
	spec, err := parseCheckRow(msc, row)
	if err != nil {
		return mesh.Request{}, err
	}
	return spec.request(ctx, t)
}
