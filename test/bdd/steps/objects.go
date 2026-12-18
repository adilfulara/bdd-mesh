package steps

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

var (
	matchRequiredColumns = []string{"resource", "namespace", "name", "jq"}
	matchAllowedColumns  = []string{"resource", "namespace", "name", "jq", "cluster"}
	goneRequiredColumns  = []string{"resource", "namespace", "name"}
	goneAllowedColumns   = []string{"resource", "namespace", "name", "cluster"}
)

func registerObjectSteps(sc *godog.ScenarioContext, t Timeouts) {
	sc.When(`^the object is created:$`, createObject)
	sc.Then(
		`^the objects eventually match:$`,
		func(ctx context.Context, tbl *godog.Table) (context.Context, error) {
			return objectsMatch(ctx, tbl, t)
		},
	)
	sc.Then(
		`^the objects eventually do not exist:$`,
		func(ctx context.Context, tbl *godog.Table) (context.Context, error) {
			return objectsGone(ctx, tbl, t)
		},
	)
}

// createObject expands the variables in the YAML object and creates it in the background.
func createObject(ctx context.Context, doc *godog.DocString) (context.Context, error) {
	msc := mesh.ScenarioFrom(ctx)
	if msc == nil {
		return ctx, errors.New("scenario is nil")
	}
	if doc == nil {
		return ctx, errors.New("object YAML doc string is required")
	}
	yamlText, err := msc.Expand(doc.Content)
	if err != nil {
		return ctx, fmt.Errorf("object YAML: %w", err)
	}
	return ctx, mesh.CreateObject(msc, []byte(yamlText))
}

// objectsMatch validates every row and compiles its jq before waiting, then checks every row in
// parallel.
func objectsMatch(ctx context.Context, tbl *godog.Table, t Timeouts) (context.Context, error) {
	return checkObjects(ctx, tbl, t, true)
}

// objectsGone validates every row before waiting, then checks in parallel that every object does
// not exist.
func objectsGone(ctx context.Context, tbl *godog.Table, t Timeouts) (context.Context, error) {
	return checkObjects(ctx, tbl, t, false)
}

func checkObjects(
	ctx context.Context,
	tbl *godog.Table,
	t Timeouts,
	match bool,
) (context.Context, error) {
	msc := mesh.ScenarioFrom(ctx)
	specs, err := parseObjectRows(msc, tbl, match)
	if err != nil {
		return ctx, err
	}
	if err := msc.Wait(ctx); err != nil {
		return ctx, err
	}
	check := mesh.CheckObjectGone
	if match {
		check = mesh.CheckObject
	}
	fns := make([]func(context.Context) error, 0, len(specs))
	for _, spec := range specs {
		fns = append(fns, func(ctx context.Context) error {
			return check(ctx, msc, spec, scenario.Every(t.CheckEvery), scenario.Within(t.Check))
		})
	}
	return ctx, scenario.Parallel(ctx, fns...)
}

// parseObjectRows runs every check that needs no cluster before Wait: table shape, required and
// allowed columns, non-empty cells, known clusters, variables, and jq compilation.
func parseObjectRows(
	msc *mesh.Scenario,
	tbl *godog.Table,
	match bool,
) ([]mesh.ObjectSpec, error) {
	required, allowed := goneRequiredColumns, goneAllowedColumns
	if match {
		required, allowed = matchRequiredColumns, matchAllowedColumns
	}
	rows, err := tableRows(msc, tbl, required...)
	if err != nil {
		return nil, err
	}
	if err := validateColumns(rows[0], allowed); err != nil {
		return nil, err
	}
	specs := make([]mesh.ObjectSpec, 0, len(rows))
	for i, row := range rows {
		spec, err := objectSpecFrom(msc, row, match)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", i+1, err)
		}
		specs = append(specs, spec)
	}
	return specs, nil
}

func objectSpecFrom(
	msc *mesh.Scenario,
	row map[string]string,
	match bool,
) (mesh.ObjectSpec, error) {
	for _, col := range []string{"resource", "name"} {
		if row[col] == "" {
			return mesh.ObjectSpec{}, fmt.Errorf("%q cell is empty", col)
		}
	}
	spec := mesh.Object(row["resource"], row["name"])
	if ns := row["namespace"]; ns != "" {
		spec = spec.In(ns)
	}
	if cluster := row["cluster"]; cluster != "" {
		if err := validateCluster(msc, cluster); err != nil {
			return mesh.ObjectSpec{}, err
		}
		spec = spec.On(cluster)
	}
	if match {
		if row[jqColumn] == "" {
			return mesh.ObjectSpec{}, errors.New(`"jq" cell is empty`)
		}
		spec = spec.Match(row[jqColumn])
	}
	return spec, mesh.ValidateObject(msc, spec)
}

func validateColumns(row map[string]string, allowed []string) error {
	for _, col := range slices.Sorted(maps.Keys(row)) {
		if !slices.Contains(allowed, col) {
			return fmt.Errorf("unknown column %q: use %s", col, strings.Join(allowed, ", "))
		}
	}
	return nil
}

func validateCluster(msc *mesh.Scenario, cluster string) error {
	cs := msc.Clusters()
	if cs == nil {
		return errors.New("scenario has no clusters")
	}
	if _, err := cs.Get(cluster); err != nil {
		return err
	}
	return nil
}
