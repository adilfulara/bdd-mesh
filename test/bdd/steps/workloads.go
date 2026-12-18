package steps

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// roles maps the optional role column to a workload preset. A new role is one new entry.
// A row with no role needs an image and gets mesh.NewWorkload.
var roles = map[string]func(name string) mesh.Workload{
	"echo": mesh.EchoServer,
	"curl": mesh.CurlClient,
}

// settings maps each optional column to the builder method it calls. A new setting is one new
// entry. An empty cell keeps the preset's value.
var settings = map[string]func(w mesh.Workload, value string) (mesh.Workload, error){
	"cluster":        func(w mesh.Workload, v string) (mesh.Workload, error) { return w.On(v), nil },
	"image":          func(w mesh.Workload, v string) (mesh.Workload, error) { return w.Image(v), nil },
	"serviceAccount": func(w mesh.Workload, v string) (mesh.Workload, error) { return w.ServiceAccount(v), nil },
	"revision":       func(w mesh.Workload, v string) (mesh.Workload, error) { return w.Revision(v), nil },
	"replicas":       setReplicas,
	"port":           setPort,
}

// The columns every workloads table must have.
var workloadColumns = []string{"name", "namespace"}

func registerWorkloadSteps(sc *godog.ScenarioContext, t Timeouts) {
	sc.Given(
		`^the workloads:$`,
		func(ctx context.Context, tbl *godog.Table) (context.Context, error) {
			return theWorkloads(ctx, tbl, t)
		},
	)
}

// theWorkloads builds the workload of every row first, so a bad row starts no work, then
// starts deploying each one and returns at once.
func theWorkloads(ctx context.Context, tbl *godog.Table, t Timeouts) (context.Context, error) {
	msc := mesh.ScenarioFrom(ctx)
	rows, err := tableRows(msc, tbl, workloadColumns...)
	if err != nil {
		return ctx, err
	}
	ws := make([]mesh.Workload, 0, len(rows))
	for _, row := range rows {
		w, err := workloadFrom(row, t)
		if err != nil {
			return ctx, err
		}
		ws = append(ws, w)
	}
	if err := mesh.ValidateWorkloads(msc, ws...); err != nil {
		return ctx, err
	}
	for i, w := range ws {
		if _, err := mesh.Deploy(msc, w); err != nil {
			return ctx, err
		}
		resolved, _ := msc.Workload(w.Name())
		msc.Logger().Debug("workload added", "name", w.Name(), "role", rows[i]["role"],
			"namespace", resolved.Namespace(), "cluster", resolved.Cluster())
	}
	return ctx, nil
}

// workloadFrom builds the workload for one table row: the role's preset (or any image), the
// ready timeout, then each setting. An unknown role or column fails, so a typo never passes
// silently.
func workloadFrom(row map[string]string, t Timeouts) (mesh.Workload, error) {
	w, err := baseWorkload(row)
	if err != nil {
		return w, err
	}
	w = w.In(row["namespace"]).ReadyWithin(t.Ready)
	for column, value := range row {
		if column == "role" || slices.Contains(workloadColumns, column) || value == "" {
			continue
		}
		set, ok := settings[column]
		if !ok {
			return w, fmt.Errorf("unknown column %q: use %s", column, names(settings))
		}
		var err error
		if w, err = set(w, value); err != nil {
			return w, fmt.Errorf("%s %q: %w", column, value, err)
		}
	}
	return w, nil
}

// baseWorkload returns the role's preset, or mesh.NewWorkload when the row has only an image.
func baseWorkload(row map[string]string) (mesh.Workload, error) {
	role, image := row["role"], row["image"]
	if role == "" {
		if image == "" {
			return mesh.Workload{}, fmt.Errorf(
				"workload %q needs a role (%s) or an image", row["name"], names(roles),
			)
		}
		return mesh.NewWorkload(row["name"], image), nil
	}
	preset, ok := roles[role]
	if !ok {
		return mesh.Workload{}, fmt.Errorf("unknown role %q: use %s", role, names(roles))
	}
	return preset(row["name"]), nil
}

func setReplicas(w mesh.Workload, value string) (mesh.Workload, error) {
	n, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return w, err
	}
	return w.Replicas(int32(n)), nil
}

// setPort reads "<service>:<target>", for example "8000:8080".
func setPort(w mesh.Workload, value string) (mesh.Workload, error) {
	s, t, ok := strings.Cut(value, ":")
	if !ok {
		return w, fmt.Errorf("want <service>:<target>")
	}
	service, err := strconv.ParseInt(s, 10, 32)
	if err != nil {
		return w, err
	}
	target, err := strconv.ParseInt(t, 10, 32)
	if err != nil {
		return w, err
	}
	return w.Port(int32(service), int32(target)), nil
}

// names lists a map's keys in order, for error messages.
func names[V any](m map[string]V) string {
	return strings.Join(slices.Sorted(maps.Keys(m)), ", ")
}
