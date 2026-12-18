package main

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/adilfulara/bdd-mesh/internal/objects"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

var fixedNow = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func newFakeClient(
	t *testing.T,
	funcs interceptor.Funcs,
	objs ...client.Object,
) client.Client {
	t.Helper()
	b := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...)
	if funcs.List != nil || funcs.Delete != nil {
		b = b.WithInterceptorFuncs(funcs)
	}
	return b.Build()
}

func makeNS(
	name, uid, scenario, runID string,
	age time.Duration,
	terminating bool,
) *corev1.Namespace {
	labels := map[string]string{}
	if scenario != "" {
		labels[objects.ScenarioLabel] = scenario
	}
	if runID != "" {
		labels[objects.RunLabel] = runID
	}
	if len(labels) == 0 {
		labels = nil
	}
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			UID:               types.UID(uid),
			Labels:            labels,
			CreationTimestamp: metav1.NewTime(fixedNow.Add(-age)),
		},
	}
	if terminating {
		del := metav1.NewTime(fixedNow.Add(-time.Minute))
		ns.DeletionTimestamp = &del
		ns.Finalizers = []string{"kubernetes"}
	}
	return ns
}

func makeClusterRole(name, uid, scenario, runID string, age time.Duration) *rbacv1.ClusterRole {
	labels := map[string]string{}
	if scenario != "" {
		labels[objects.ScenarioLabel] = scenario
	}
	if runID != "" {
		labels[objects.RunLabel] = runID
	}
	if len(labels) == 0 {
		labels = nil
	}
	return &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			UID:               types.UID(uid),
			Labels:            labels,
			CreationTimestamp: metav1.NewTime(fixedNow.Add(-age)),
		},
	}
}

func runSweep(
	t *testing.T,
	cs *mesh.Clusters,
	disc discoverFunc,
	args ...string,
) (code int, stdout, stderr string) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	r := runner{
		loadClusters: func(string) (*mesh.Clusters, error) { return cs, nil },
		discover:     disc,
		now:          func() time.Time { return fixedNow },
		stdout:       &outBuf,
		stderr:       &errBuf,
	}
	code = r.run(t.Context(), args)
	return code, outBuf.String(), errBuf.String()
}

func singleCluster(t *testing.T, cl client.Client) *mesh.Clusters {
	t.Helper()
	cs, err := mesh.NewClusters("cluster-1", map[string]client.Client{"cluster-1": cl})
	if err != nil {
		t.Fatal(err)
	}
	return cs
}

func staticDiscovery() []*metav1.APIResourceList {
	return []*metav1.APIResourceList{
		{
			GroupVersion: "v1",
			APIResources: []metav1.APIResource{
				{
					Name:       "namespaces",
					Namespaced: false,
					Kind:       "Namespace",
					Verbs:      metav1.Verbs{"get", "list", "delete"},
				},
				{
					Name:       "namespaces/status",
					Namespaced: false,
					Kind:       "Namespace",
					Verbs:      metav1.Verbs{"get", "update"},
				},
				{
					Name:       "configmaps",
					Namespaced: true,
					Kind:       "ConfigMap",
					Verbs:      metav1.Verbs{"get", "list", "delete"},
				},
				{
					Name:       "nodes",
					Namespaced: false,
					Kind:       "Node",
					Verbs:      metav1.Verbs{"get", "list"},
				},
			},
		},
		{
			GroupVersion: "rbac.authorization.k8s.io/v1",
			APIResources: []metav1.APIResource{
				{
					Name:         "clusterroles",
					SingularName: "clusterrole",
					Namespaced:   false,
					Kind:         "ClusterRole",
					Verbs:        metav1.Verbs{"get", "list", "delete"},
				},
				{
					Name:       "clusterroles/status",
					Namespaced: false,
					Kind:       "ClusterRole",
					Verbs:      metav1.Verbs{"get", "list", "delete"},
				},
			},
		},
		{
			GroupVersion: "apiextensions.k8s.io/v1",
			APIResources: []metav1.APIResource{
				{
					Name:         "customresourcedefinitions",
					SingularName: "customresourcedefinition",
					ShortNames:   []string{"crd", "crds", "crdal"},
					Namespaced:   false,
					Kind:         "CustomResourceDefinition",
					Verbs:        metav1.Verbs{"get", "list", "delete"},
				},
			},
		},
	}
}

func TestSweepFlagValidation(t *testing.T) {
	cl := newFakeClient(t, interceptor.Funcs{})
	cs := singleCluster(t, cl)

	cases := map[string]struct {
		args []string
		want string
	}{
		"missing filter": {
			args: []string{"-clusters", "clusters.yaml"},
			want: "at least one of -run or -older-than is required",
		},
		"empty run flag": {
			args: []string{"-clusters", "clusters.yaml", "-run", "", "-older-than", "1h"},
			want: "-run must not be empty",
		},
		"zero older-than": {
			args: []string{"-clusters", "clusters.yaml", "-older-than", "0s", "-run", "ci-1"},
			want: "-older-than must be greater than zero",
		},
		"negative older-than": {
			args: []string{"-clusters", "clusters.yaml", "-older-than", "-5m"},
			want: "-older-than must be greater than zero",
		},
		"empty cluster flag": {
			args: []string{"-clusters", "clusters.yaml", "-cluster", "", "-run", "ci-1"},
			want: "-cluster must not be empty",
		},
		"unknown cluster": {
			args: []string{"-clusters", "clusters.yaml", "-cluster", "nope", "-run", "ci-1"},
			want: `unknown cluster "nope"`,
		},
		"unexpected positional arg": {
			args: []string{"-clusters", "clusters.yaml", "-run", "ci-1", "extra"},
			want: "unexpected arguments",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			code, _, stderr := runSweep(t, cs, nil, tc.args...)
			if code != 1 || !strings.Contains(stderr, tc.want) {
				t.Fatalf("code=%d stderr=%q, want exit 1 containing %q", code, stderr, tc.want)
			}
		})
	}
}

func TestSweepDryRunAndDeleteWithFiltersAndAND(t *testing.T) {
	oldRunA := makeNS("ns-old-a", "uid-1", "aaaa1111", "run-a", 3*time.Hour, false)
	newRunA := makeNS("ns-new-a", "uid-2", "bbbb2222", "run-a", 10*time.Minute, false)
	oldRunB := makeNS("ns-old-b", "uid-3", "cccc3333", "run-b", 3*time.Hour, false)
	oldNoRun := makeNS("ns-old-norun", "uid-4", "dddd4444", "", 3*time.Hour, false)

	cl := newFakeClient(t, interceptor.Funcs{}, oldRunA, newRunA, oldRunB, oldNoRun)
	cs := singleCluster(t, cl)

	// Dry run with -older-than 1h: matches oldRunA, oldRunB, oldNoRun (prints run -).
	code, stdout, stderr := runSweep(t, cs, nil, "-older-than", "1h")
	if code != 0 || stderr != "" {
		t.Fatalf("dry run failed: code=%d stderr=%q", code, stderr)
	}
	for _, want := range []string{
		"would delete cluster-1 namespaces ns-old-a (scenario aaaa1111, run run-a, age 3h0m0s)",
		"would delete cluster-1 namespaces ns-old-b (scenario cccc3333, run run-b, age 3h0m0s)",
		"would delete cluster-1 namespaces ns-old-norun (scenario dddd4444, run -, age 3h0m0s)",
		"summary: 3 would delete, 0 terminating, 0 errors",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("dry run stdout lacks %q:\n%s", want, stdout)
		}
	}
	if strings.Contains(stdout, "ns-new-a") {
		t.Errorf("dry run matched newer namespace:\n%s", stdout)
	}
	// Nothing was deleted in dry run.
	if err := cl.Get(t.Context(), client.ObjectKey{Name: "ns-old-a"}, &corev1.Namespace{}); err != nil {
		t.Fatalf("dry run deleted ns-old-a: %v", err)
	}

	// Delete with BOTH -run run-a AND -older-than 1h: only ns-old-a matches both.
	code, stdout, stderr = runSweep(t, cs, nil, "-run", "run-a", "-older-than", "1h", "-delete")
	if code != 0 || stderr != "" {
		t.Fatalf("delete AND failed: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(
		stdout,
		"deleted cluster-1 namespaces ns-old-a (scenario aaaa1111, run run-a, age 3h0m0s)",
	) {
		t.Errorf("stdout lacks deleted ns-old-a:\n%s", stdout)
	}
	if !strings.Contains(stdout, "summary: 1 deleted, 0 terminating, 0 errors") {
		t.Errorf("unexpected summary:\n%s", stdout)
	}
	if err := cl.Get(
		t.Context(), client.ObjectKey{Name: "ns-old-a"}, &corev1.Namespace{},
	); !apierrors.IsNotFound(err) {
		t.Errorf("ns-old-a should be deleted, got %v", err)
	}
	for _, keep := range []string{"ns-new-a", "ns-old-b", "ns-old-norun"} {
		if err := cl.Get(t.Context(), client.ObjectKey{Name: keep}, &corev1.Namespace{}); err != nil {
			t.Errorf("%s should stay, got %v", keep, err)
		}
	}
}

func TestSweepIgnoresUnlabeledEvenWhenServerIgnoresSelector(t *testing.T) {
	unlabeled := makeNS("ns-user", "uid-u", "", "", 5*time.Hour, false)
	emptyScenario := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ns-empty-scenario",
			UID:  "uid-e",
			Labels: map[string]string{
				objects.ScenarioLabel: "",
				objects.RunLabel:      "ci-1",
			},
			CreationTimestamp: metav1.NewTime(fixedNow.Add(-5 * time.Hour)),
		},
	}
	wrongRun := makeNS("ns-wrong-run", "uid-w", "1111aaaa", "ci-other", 5*time.Hour, false)
	valid := makeNS("ns-valid", "uid-v", "2222bbbb", "ci-1", 5*time.Hour, false)

	// Simulate a broken server that ignores every label selector on List.
	ignoreSelector := interceptor.Funcs{
		List: func(
			ctx context.Context,
			c client.WithWatch,
			list client.ObjectList,
			_ ...client.ListOption,
		) error {
			return c.List(ctx, list)
		},
	}
	cl := newFakeClient(t, ignoreSelector, unlabeled, emptyScenario, wrongRun, valid)
	cs := singleCluster(t, cl)

	code, stdout, stderr := runSweep(t, cs, nil, "-run", "ci-1", "-delete")
	if code != 0 || stderr != "" {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, "deleted cluster-1 namespaces ns-valid") ||
		!strings.Contains(stdout, "summary: 1 deleted, 0 terminating, 0 errors") {
		t.Fatalf("unexpected stdout:\n%s", stdout)
	}
	for _, keep := range []string{"ns-user", "ns-empty-scenario", "ns-wrong-run"} {
		if err := cl.Get(t.Context(), client.ObjectKey{Name: keep}, &corev1.Namespace{}); err != nil {
			t.Errorf("protected/unmatched %s was deleted: %v", keep, err)
		}
	}
	if err := cl.Get(
		t.Context(), client.ObjectKey{Name: "ns-valid"}, &corev1.Namespace{},
	); !apierrors.IsNotFound(err) {
		t.Errorf("ns-valid was not deleted: %v", err)
	}
}

func TestSweepProtectedNamespacesNeverTouched(t *testing.T) {
	protected := []string{
		"default",
		"kube-system",
		"kube-public",
		"kube-node-lease",
		"istio-system",
		"istio-ingress",
	}
	objs := make([]client.Object, 0, len(protected)+1)
	for _, name := range protected {
		objs = append(
			objs,
			makeNS(name, "uid-p-"+name, "abcd1234", "ci-1", 10*time.Hour, false),
		)
	}
	objs = append(
		objs,
		makeNS("ns-test-abcd1234", "uid-ok", "abcd1234", "ci-1", 10*time.Hour, false),
	)

	cl := newFakeClient(t, interceptor.Funcs{}, objs...)
	cs := singleCluster(t, cl)

	code, stdout, stderr := runSweep(t, cs, nil, "-run", "ci-1", "-delete")
	if code != 0 || stderr != "" {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, "summary: 1 deleted, 0 terminating, 0 errors") {
		t.Fatalf("unexpected stdout:\n%s", stdout)
	}
	for _, name := range protected {
		if strings.Contains(stdout, " "+name+" ") {
			t.Errorf("protected namespace %s appeared in output:\n%s", name, stdout)
		}
		if err := cl.Get(t.Context(), client.ObjectKey{Name: name}, &corev1.Namespace{}); err != nil {
			t.Errorf("protected namespace %s was deleted: %v", name, err)
		}
	}
}

func TestSweepTerminatingSkippedAndNotFoundCountsAsDeleted(t *testing.T) {
	termNS := makeNS("ns-terminating", "uid-term", "aaaa1111", "ci-1", 2*time.Hour, true)
	goneNS := makeNS("ns-race-gone", "uid-gone", "bbbb2222", "ci-1", 2*time.Hour, false)

	var deleteCalls []string
	funcs := interceptor.Funcs{
		Delete: func(
			ctx context.Context,
			c client.WithWatch,
			obj client.Object,
			opts ...client.DeleteOption,
		) error {
			deleteCalls = append(deleteCalls, obj.GetName())
			if obj.GetName() == "ns-race-gone" {
				return apierrors.NewNotFound(
					schema.GroupResource{Resource: "namespaces"},
					obj.GetName(),
				)
			}
			return c.Delete(ctx, obj, opts...)
		},
	}
	cl := newFakeClient(t, funcs, termNS, goneNS)
	cs := singleCluster(t, cl)

	code, stdout, stderr := runSweep(t, cs, nil, "-run", "ci-1", "-delete")
	if code != 0 || stderr != "" {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	if !slices.Equal(deleteCalls, []string{"ns-race-gone"}) {
		t.Errorf("delete calls = %v, want only [ns-race-gone]", deleteCalls)
	}
	for _, want := range []string{
		"terminating cluster-1 namespaces ns-terminating (scenario aaaa1111, run ci-1, age 2h0m0s)",
		"deleted cluster-1 namespaces ns-race-gone (scenario bbbb2222, run ci-1, age 2h0m0s)",
		"summary: 1 deleted, 1 terminating, 0 errors",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout lacks %q:\n%s", want, stdout)
		}
	}
}

func TestSweepDeletePassesUIDPreconditionAndBackgroundPropagation(t *testing.T) {
	ns := makeNS("ns-check-opts", "uid-exact-99", "deadbeef", "ci-9", 2*time.Hour, false)

	var gotUID types.UID
	var gotPolicy metav1.DeletionPropagation
	funcs := interceptor.Funcs{
		Delete: func(
			ctx context.Context,
			c client.WithWatch,
			obj client.Object,
			opts ...client.DeleteOption,
		) error {
			var do client.DeleteOptions
			do.ApplyOptions(opts)
			if do.Preconditions != nil && do.Preconditions.UID != nil {
				gotUID = *do.Preconditions.UID
			}
			if do.PropagationPolicy != nil {
				gotPolicy = *do.PropagationPolicy
			}
			return c.Delete(ctx, obj, opts...)
		},
	}
	cl := newFakeClient(t, funcs, ns)
	cs := singleCluster(t, cl)

	code, _, stderr := runSweep(t, cs, nil, "-run", "ci-9", "-delete")
	if code != 0 || stderr != "" {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	if gotUID != "uid-exact-99" {
		t.Errorf("Preconditions.UID = %q, want uid-exact-99", gotUID)
	}
	if gotPolicy != metav1.DeletePropagationBackground {
		t.Errorf("PropagationPolicy = %q, want Background", gotPolicy)
	}
}

func TestSweepPaginationUsesLimit500AndContinue(t *testing.T) {
	ns1 := makeNS("ns-page-1", "uid-1", "a1", "ci-p", 2*time.Hour, false)
	ns2 := makeNS("ns-page-2", "uid-2", "a2", "ci-p", 2*time.Hour, false)
	ns3 := makeNS("ns-page-3", "uid-3", "a3", "ci-p", 2*time.Hour, false)

	// Capture both pages before deletes run, like an API server's resourceVersion snapshot.
	toUnstructured := func(ns *corev1.Namespace) unstructured.Unstructured {
		raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(ns)
		if err != nil {
			t.Fatal(err)
		}
		u := unstructured.Unstructured{Object: raw}
		u.SetGroupVersionKind(schema.GroupVersionKind{Version: "v1", Kind: "Namespace"})
		return u
	}
	page1 := []unstructured.Unstructured{toUnstructured(ns1), toUnstructured(ns2)}
	page2 := []unstructured.Unstructured{toUnstructured(ns3)}

	var seenLimits []int64
	var seenTokens []string
	funcs := interceptor.Funcs{
		List: func(
			_ context.Context,
			_ client.WithWatch,
			list client.ObjectList,
			opts ...client.ListOption,
		) error {
			var lo client.ListOptions
			lo.ApplyOptions(opts)
			seenLimits = append(seenLimits, lo.Limit)
			seenTokens = append(seenTokens, lo.Continue)

			ul := list.(*unstructured.UnstructuredList)
			switch lo.Continue {
			case "":
				ul.Items = slices.Clone(page1)
				ul.SetContinue("page-2-token")
			case "page-2-token":
				ul.Items = slices.Clone(page2)
				ul.SetContinue("")
			default:
				return errors.New("unexpected continue token: " + lo.Continue)
			}
			return nil
		},
	}
	cl := newFakeClient(t, funcs, ns1, ns2, ns3)
	cs := singleCluster(t, cl)

	code, stdout, stderr := runSweep(t, cs, nil, "-run", "ci-p", "-delete")
	if code != 0 || stderr != "" {
		t.Fatalf("code=%d stderr=%q", code, stderr)
	}
	if !slices.Equal(seenLimits, []int64{500, 500}) {
		t.Errorf("limits = %v, want [500 500]", seenLimits)
	}
	if !slices.Equal(seenTokens, []string{"", "page-2-token"}) {
		t.Errorf("continue tokens = %v, want [\"\" \"page-2-token\"]", seenTokens)
	}
	if !strings.Contains(stdout, "summary: 3 deleted, 0 terminating, 0 errors") {
		t.Fatalf("stdout:\n%s", stdout)
	}
	for _, name := range []string{"ns-page-1", "ns-page-2", "ns-page-3"} {
		if err := cl.Get(
			t.Context(), client.ObjectKey{Name: name}, &corev1.Namespace{},
		); !apierrors.IsNotFound(err) {
			t.Errorf("%s not deleted: %v", name, err)
		}
	}
}

func TestSweepAllowlistExtraResourcesAndCRDRefusal(t *testing.T) {
	ns := makeNS("ns-one", "uid-ns", "s1", "ci-1", 2*time.Hour, false)
	roleMatch := makeClusterRole("bdd-role-match", "uid-r1", "s1", "ci-1", 2*time.Hour)
	roleOther := makeClusterRole("bdd-role-other", "uid-r2", "", "", 2*time.Hour)

	cl := newFakeClient(t, interceptor.Funcs{}, ns, roleMatch, roleOther)
	cs := singleCluster(t, cl)

	// Default sweep touches only namespaces and never calls discovery.
	discCalled := false
	disc := func(context.Context, string) ([]*metav1.APIResourceList, error) {
		discCalled = true
		return staticDiscovery(), nil
	}
	code, stdout, stderr := runSweep(t, cs, disc, "-run", "ci-1", "-delete")
	if code != 0 || stderr != "" {
		t.Fatalf("default sweep: code=%d stderr=%q", code, stderr)
	}
	if discCalled {
		t.Error("default sweep called discovery, want namespaces-only without discovery")
	}
	if err := cl.Get(
		t.Context(), client.ObjectKey{Name: "bdd-role-match"}, &rbacv1.ClusterRole{},
	); err != nil {
		t.Errorf("default sweep deleted ClusterRole: %v", err)
	}
	if !strings.Contains(stdout, "summary: 1 deleted, 0 terminating, 0 errors") {
		t.Errorf("stdout:\n%s", stdout)
	}

	// With -extra-resources clusterroles.rbac.authorization.k8s.io, sweeps the labeled ClusterRole.
	code, stdout, stderr = runSweep(
		t, cs, disc,
		"-run", "ci-1",
		"-extra-resources", "clusterroles.rbac.authorization.k8s.io",
		"-delete",
	)
	if code != 0 || stderr != "" {
		t.Fatalf("extra-resources sweep: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(
		stdout,
		"deleted cluster-1 clusterroles.rbac.authorization.k8s.io bdd-role-match",
	) {
		t.Errorf("stdout lacks deleted ClusterRole:\n%s", stdout)
	}
	if err := cl.Get(
		t.Context(), client.ObjectKey{Name: "bdd-role-match"}, &rbacv1.ClusterRole{},
	); !apierrors.IsNotFound(err) {
		t.Errorf("bdd-role-match not deleted: %v", err)
	}
	if err := cl.Get(
		t.Context(), client.ObjectKey{Name: "bdd-role-other"}, &rbacv1.ClusterRole{},
	); err != nil {
		t.Errorf("unlabeled bdd-role-other was deleted: %v", err)
	}

	// CRD refusal (by name, with group, short name, and via discovery Kind check).
	for _, bad := range []string{
		"customresourcedefinitions",
		"customresourcedefinitions.apiextensions.k8s.io",
		"crd",
		"crdal", // resolved through discovery to Kind CustomResourceDefinition
	} {
		t.Run("refuses "+bad, func(t *testing.T) {
			code, _, stderr := runSweep(t, cs, disc, "-run", "ci-1", "-extra-resources", bad)
			if code != 1 || !strings.Contains(stderr, "customresourcedefinitions") {
				t.Fatalf("extra=%q: code=%d stderr=%q, want CRD refusal", bad, code, stderr)
			}
		})
	}

	// Refuses namespaced resource and resource without delete verb.
	for _, tc := range []struct{ res, want string }{
		{"configmaps", "is namespaced"},
		{"nodes", "does not support list and delete"},
		{"clusterroles/status", "subresources are not allowed"},
	} {
		t.Run("refuses "+tc.res, func(t *testing.T) {
			code, _, stderr := runSweep(t, cs, disc, "-run", "ci-1", "-extra-resources", tc.res)
			if code != 1 || !strings.Contains(stderr, tc.want) {
				t.Fatalf("extra=%q: code=%d stderr=%q, want %q", tc.res, code, stderr, tc.want)
			}
		})
	}
}

func TestSweepMultiClusterAndUnreachableClusterContinues(t *testing.T) {
	westNS := makeNS("ns-west", "uid-w", "w1", "ci-m", 2*time.Hour, false)
	eastNS := makeNS("ns-east", "uid-e", "e1", "ci-m", 2*time.Hour, false)

	// -cluster selects only one cluster.
	westCl := newFakeClient(t, interceptor.Funcs{}, westNS)
	eastCl := newFakeClient(t, interceptor.Funcs{}, eastNS)
	cs, err := mesh.NewClusters("west", map[string]client.Client{"west": westCl, "east": eastCl})
	if err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runSweep(t, cs, nil, "-cluster", "east", "-run", "ci-m", "-delete")
	if code != 0 || stderr != "" {
		t.Fatalf("-cluster east: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, "deleted east namespaces ns-east") ||
		strings.Contains(stdout, "ns-west") {
		t.Fatalf("stdout:\n%s", stdout)
	}
	if err := westCl.Get(t.Context(), client.ObjectKey{Name: "ns-west"}, &corev1.Namespace{}); err != nil {
		t.Errorf("west namespace was touched when -cluster=east: %v", err)
	}

	// Unreachable cluster fails but sweep keeps going on the remaining cluster and exits 1.
	downCl := newFakeClient(t, interceptor.Funcs{
		List: func(
			context.Context, client.WithWatch, client.ObjectList, ...client.ListOption,
		) error {
			return errors.New("connection refused")
		},
	})
	healthyCl := newFakeClient(
		t,
		interceptor.Funcs{},
		makeNS("ns-ok", "uid-ok", "s1", "ci-m", 2*time.Hour, false),
	)
	csMulti, err := mesh.NewClusters(
		"down",
		map[string]client.Client{"down": downCl, "healthy": healthyCl},
	)
	if err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr = runSweep(t, csMulti, nil, "-run", "ci-m", "-delete")
	if code != 1 {
		t.Fatalf("code = %d, want 1 when one cluster failed", code)
	}
	if !strings.Contains(stdout, "deleted healthy namespaces ns-ok") ||
		!strings.Contains(stdout, "summary: 1 deleted, 0 terminating, 1 errors") {
		t.Errorf("stdout:\n%s", stdout)
	}
	if !strings.Contains(stderr, `cluster "down"`) ||
		!strings.Contains(stderr, "connection refused") {
		t.Errorf("stderr lacks unreachable cluster error:\n%s", stderr)
	}
	if err := healthyCl.Get(
		t.Context(), client.ObjectKey{Name: "ns-ok"}, &corev1.Namespace{},
	); !apierrors.IsNotFound(err) {
		t.Errorf("healthy cluster namespace was not deleted: %v", err)
	}
}

func TestSweepStillSweepsNamespacesWhenDiscoveryFails(t *testing.T) {
	ns := makeNS("ns-one", "uid-ns", "s1", "ci-1", 2*time.Hour, false)
	cl := newFakeClient(t, interceptor.Funcs{}, ns)
	disc := func(context.Context, string) ([]*metav1.APIResourceList, error) {
		return nil, errors.New("discovery is down")
	}
	code, stdout, _ := runSweep(t, singleCluster(t, cl), disc,
		"-run", "ci-1", "-extra-resources", "clusterroles.rbac.authorization.k8s.io", "-delete")
	if code != 1 || !strings.Contains(stdout, "deleted cluster-1 namespaces ns-one") {
		t.Fatalf("code=%d, want 1 and the namespace deleted anyway; stdout:\n%s", code, stdout)
	}
}

func TestSweepRefusesToDeleteWithoutUID(t *testing.T) {
	ns := makeNS("ns-one", "", "s1", "ci-1", 2*time.Hour, false)
	cl := newFakeClient(t, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if u, ok := list.(*unstructured.UnstructuredList); ok {
				for i := range u.Items {
					u.Items[i].SetUID("")
				}
			}
			return nil
		},
	}, ns)
	code, _, stderr := runSweep(t, singleCluster(t, cl), nil, "-run", "ci-1", "-delete")
	if code != 1 || !strings.Contains(stderr, "no UID") {
		t.Fatalf("code=%d stderr=%q, want a refusal", code, stderr)
	}
	if err := cl.Get(t.Context(), client.ObjectKey{Name: "ns-one"}, &corev1.Namespace{}); err != nil {
		t.Fatalf("namespace without UID was deleted: %v", err)
	}
}
