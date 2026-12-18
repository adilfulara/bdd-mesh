package steps

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/cucumber/godog"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func testObjectMapper() meta.RESTMapper {
	m := meta.NewDefaultRESTMapper([]schema.GroupVersion{{Group: "", Version: "v1"}})
	m.Add(
		schema.GroupVersionKind{Group: "", Version: "v1", Kind: "ConfigMap"},
		meta.RESTScopeNamespace,
	)
	return m
}

func TestObjectStepsFailFastBeforeWait(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(clientgoscheme.Scheme).Build()
	cs, err := mesh.NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		mesh.WithRESTMapper("cluster-1", testObjectMapper()),
	)
	if err != nil {
		t.Fatal(err)
	}
	sc := mesh.NewScenario(
		t.Context(),
		cs,
		mesh.Options{Scenario: scenario.Options{Timeout: time.Minute}},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })

	// Blocks until scenario ends: bad tables and unknown variables must fail without waiting.
	if err := sc.Go("slow-setup", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	ctx := mesh.WithScenario(t.Context(), sc)
	timeouts := DefaultConfig().Timeouts

	matchCases := map[string]struct {
		tbl  *godog.Table
		want string
	}{
		"missing column": {
			tbl:  makeTable(t, []string{"resource", "name", "jq"}, []string{"cm", "x", "true"}),
			want: `no "namespace" column`,
		},
		"unknown column": {
			tbl: makeTable(
				t,
				[]string{"resource", "namespace", "name", "jq", "bogus"},
				[]string{"cm", "ns", "x", "true", "1"},
			),
			want: `unknown column "bogus"`,
		},
		"empty table": {
			tbl:  makeTable(t, []string{"resource", "namespace", "name", "jq"}),
			want: "at least one row",
		},
		"empty resource": {
			tbl: makeTable(
				t,
				[]string{"resource", "namespace", "name", "jq"},
				[]string{"", "ns", "x", "true"},
			),
			want: `"resource" cell is empty`,
		},
		"empty name": {
			tbl: makeTable(
				t,
				[]string{"resource", "namespace", "name", "jq"},
				[]string{"cm", "ns", "", "true"},
			),
			want: `"name" cell is empty`,
		},
		"empty jq": {
			tbl: makeTable(
				t,
				[]string{"resource", "namespace", "name", "jq"},
				[]string{"cm", "ns", "x", ""},
			),
			want: `"jq" cell is empty`,
		},
		"unknown cluster": {
			tbl: makeTable(
				t,
				[]string{"resource", "namespace", "name", "jq", "cluster"},
				[]string{"cm", "ns", "x", "true", "nope"},
			),
			want: `unknown cluster "nope"`,
		},
		"unknown variable in name": {
			tbl: makeTable(
				t,
				[]string{"resource", "namespace", "name", "jq"},
				[]string{"cm", "ns", "cfg-$nope", "true"},
			),
			want: `row 1, column "name": unknown variable "nope"`,
		},
		"unknown variable in jq": {
			tbl: makeTable(
				t,
				[]string{"resource", "namespace", "name", "jq"},
				[]string{"cm", "ns", "x", ".metadata.uid == $nope"},
			),
			want: "$nope",
		},
		"bad jq syntax": {
			tbl: makeTable(
				t,
				[]string{"resource", "namespace", "name", "jq"},
				[]string{"cm", "ns", "x", ".a == ("},
			),
			want: "parse jq",
		},
	}
	for name, tc := range matchCases {
		t.Run("match/"+name, func(t *testing.T) {
			_, err := objectsMatch(ctx, tc.tbl, timeouts)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}

	goneUnknownCol := makeTable(
		t,
		[]string{"resource", "namespace", "name", "jq"},
		[]string{"cm", "ns", "x", "true"},
	)
	if _, err := objectsGone(ctx, goneUnknownCol, timeouts); err == nil ||
		!strings.Contains(err.Error(), `unknown column "jq"`) {
		t.Fatalf("gone unknown col err = %v", err)
	}
}

func TestCreateAndCheckObjectStepsEndToEnd(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(clientgoscheme.Scheme).Build()
	cs, err := mesh.NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		mesh.WithRESTMapper("cluster-1", testObjectMapper()),
	)
	if err != nil {
		t.Fatal(err)
	}
	sc := mesh.NewScenario(t.Context(), cs, mesh.Options{
		Scenario: scenario.Options{Timeout: time.Minute},
		Vars:     map[string]string{"host": "echo.example.com"},
	})
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	ctx := mesh.WithScenario(t.Context(), sc)

	doc := &godog.DocString{
		MediaType: "yaml",
		Content: `apiVersion: v1
kind: ConfigMap
metadata: {name: cfg-${suffix}, namespace: ns-server}
data: {host: $host, price: $$5}
`,
	}
	if _, err := createObject(ctx, doc); err != nil {
		t.Fatalf("createObject: %v", err)
	}

	fast := Timeouts{Check: time.Second, CheckEvery: time.Millisecond}
	matchTbl := makeTable(
		t,
		[]string{"resource", "namespace", "name", "jq"},
		[]string{
			"configmap",
			"ns-server",
			"cfg-$suffix",
			`.data.host == $host and .data.price == "$5"`,
		},
	)
	if _, err := objectsMatch(ctx, matchTbl, fast); err != nil {
		t.Fatalf("objectsMatch: %v", err)
	}

	goneTbl := makeTable(
		t,
		[]string{"resource", "namespace", "name"},
		[]string{"configmap", "ns-server", "does-not-exist"},
	)
	if _, err := objectsGone(ctx, goneTbl, fast); err != nil {
		t.Fatalf("objectsGone: %v", err)
	}

	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatalf("Teardown: %v", err)
	}
	key := client.ObjectKey{Namespace: sc.Namespace("ns-server"), Name: "cfg-" + sc.Suffix()}
	if err := cl.Get(t.Context(), key, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("after Teardown: want NotFound, got %v", err)
	}
}

func TestCreateObjectStepErrors(t *testing.T) {
	if _, err := createObject(t.Context(), nil); err == nil ||
		!strings.Contains(err.Error(), "scenario is nil") {
		t.Fatalf("createObject without scenario err = %v, want scenario is nil", err)
	}
	sc := mesh.NewScenario(t.Context(), nil, mesh.Options{})
	ctx := mesh.WithScenario(t.Context(), sc)
	doc := &godog.DocString{Content: "metadata: {name: $nope}\n"}
	if _, err := createObject(ctx, doc); err == nil ||
		!strings.Contains(err.Error(), `object YAML: unknown variable "nope"`) {
		t.Fatalf("err = %v, want the unknown variable named", err)
	}
}
