package steps

import (
	"context"
	"fmt"
	"strconv"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/internal/controlplane"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func registerGatewaySteps(sc *godog.ScenarioContext, t Timeouts) {
	sc.Given(`^"([^"]*)" is exposed at "([^"]*)"$`, expose)
	sc.Then(
		`^the gateway responses are eventually:$`,
		func(ctx context.Context, tbl *godog.Table) (context.Context, error) {
			return gatewayResponsesEventually(ctx, tbl, t)
		},
	)
}

// expose starts exposing workloadName at host through the ingress gateway and returns at once.
func expose(ctx context.Context, workloadName, host string) (context.Context, error) {
	msc := mesh.ScenarioFrom(ctx)
	if err := controlplane.Expose(msc, workloadName, host); err != nil {
		return ctx, err
	}
	msc.Logger().Debug("expose registered", "workload", workloadName, "host", host)
	return ctx, nil
}

// gatewayResponsesEventually validates every table row before waiting on setup, then runs all
// gateway checks in parallel.
func gatewayResponsesEventually(
	ctx context.Context,
	tbl *godog.Table,
	t Timeouts,
) (context.Context, error) {
	msc := mesh.ScenarioFrom(ctx)
	rows, err := tableRows(msc, tbl, "host", "path", "status")
	if err != nil {
		return ctx, err
	}
	reqs := make([]mesh.GatewayRequest, 0, len(rows))
	for _, row := range rows {
		req, err := parseGatewayRow(row, t)
		if err != nil {
			return ctx, err
		}
		reqs = append(reqs, req)
	}
	if err := msc.Wait(ctx); err != nil {
		return ctx, err
	}
	fns := make([]func(context.Context) error, 0, len(reqs))
	for _, req := range reqs {
		msc.Logger().Debug("check registered", "task", req.Name(), "want", req.Status())
		fns = append(fns, func(ctx context.Context) error {
			return mesh.CheckGateway(
				ctx, msc, req,
				scenario.Every(t.CheckEvery), scenario.Within(t.Check),
			)
		})
	}
	return ctx, scenario.Parallel(ctx, fns...)
}

// parseGatewayRow validates the columns and values of one gateway responses table row.
func parseGatewayRow(row map[string]string, t Timeouts) (mesh.GatewayRequest, error) {
	for col := range row {
		switch col {
		case "host", "path", "status":
		default:
			return mesh.GatewayRequest{}, fmt.Errorf(
				"unknown column %q: use host, path, status",
				col,
			)
		}
	}
	code, err := strconv.Atoi(row["status"])
	if err != nil {
		return mesh.GatewayRequest{}, fmt.Errorf(
			"status %q: want an HTTP status (100-599): %w",
			row["status"],
			err,
		)
	}
	req := mesh.Gateway().GET(row["host"], row["path"]).Expect(code).Timeout(t.Call)
	if err := req.Validate(); err != nil {
		return mesh.GatewayRequest{}, err
	}
	return req, nil
}
