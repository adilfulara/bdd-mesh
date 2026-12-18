package mesh

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

// fakeSc returns a scenario on one fake cluster named cluster-1, and that cluster's client.
func fakeSc(t *testing.T, objs ...client.Object) (*Scenario, client.Client) {
	t.Helper()
	cs := testClusters(t, objs...)
	sc := NewScenario(t.Context(), cs, Options{Scenario: scenario.Options{Timeout: time.Minute}})
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	cl, err := cs.Get("cluster-1")
	if err != nil {
		t.Fatal(err)
	}
	return sc, cl
}

func TestWorkloadBuildersReturnCopies(t *testing.T) {
	base := CurlClient("curl").In("ns-a")
	changed := base.In("ns-b").
		On("cluster-2").
		Image("img:1").
		Replicas(3).
		Port(80, 8080).
		ServiceAccount("other").
		Command("/app").
		Args("-v").
		Env("A", "1").
		Env("A", "2")
	if base.Namespace() != "ns-a" || base.Cluster() != "" || base.image != curlImage ||
		base.replicas != 1 || base.ServicePort() != 0 || base.ServiceAccountName() != "curl" {
		t.Errorf("builder changed the base: %+v", base)
	}
	if changed.Namespace() != "ns-b" || changed.Cluster() != "cluster-2" ||
		changed.image != "img:1" ||
		changed.replicas != 3 ||
		changed.ServicePort() != 80 ||
		changed.TargetPort() != 8080 ||
		changed.ServiceAccountName() != "other" ||
		!slices.Equal(changed.command, []string{"/app"}) ||
		!slices.Equal(changed.args, []string{"-v"}) ||
		len(changed.env) != 1 || changed.env[0].Value != "2" ||
		len(base.env) != 0 {
		t.Errorf("builder lost a change: %+v", changed)
	}
}

func TestWorkloadCopiesMapsAndSlices(t *testing.T) {
	base := CurlClient("curl")
	copyOf := base.In("ns-a")
	copyOf.command[0] = "/bin/false"
	copyOf.labels["app"] = "changed"
	base.Labels()["app"] = "changed"
	if base.command[0] != "/bin/sleep" || base.labels["app"] != "curl" {
		t.Errorf("copies share memory with the base: %+v", base)
	}
}

func TestWorkloadValidate(t *testing.T) {
	tests := []struct {
		name string
		w    Workload
		want string // empty means valid
	}{
		{"echo preset", EchoServer("echo").In("ns-server"), ""},
		{"curl preset", CurlClient("curl").In("ns-client"), ""},
		{"any image", NewWorkload("api", echoImage).In("ns").Port(80, 8080), ""},
		{"empty command", NewWorkload("api", echoImage).In("ns").Command(""), "command must not"},
		{
			"env without name",
			NewWorkload("api", echoImage).In("ns").Env("", "x"),
			"env needs a name",
		},
		{"no namespace", EchoServer("echo"), "namespace is required"},
		{"bad name", EchoServer("Echo_1").In("ns"), `name "Echo_1"`},
		{"long namespace", EchoServer("echo").In(strings.Repeat("a", 55)), "longer than"},
		{"no replicas", EchoServer("echo").In("ns").Replicas(0), "replicas is 0"},
		{"no image", EchoServer("echo").In("ns").Image(""), "image is required"},
		{
			"service port without target",
			CurlClient("c").In("ns").Port(80, 0),
			"needs a target port",
		},
		{"port out of range", EchoServer("echo").In("ns").Port(70000, 8080), "out of range"},
		{"revision", EchoServer("echo").In("ns").Revision("stable"), ""},
		{"bad revision", EchoServer("echo").In("ns").Revision("not prod"), `revision "not prod"`},
		{
			"no service account",
			EchoServer("echo").In("ns").ServiceAccount(""),
			"service account is required",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.w.Validate()
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("want valid, got %v", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("want error with %q, got %v", tc.want, err)
			}
		})
	}
}

func TestActionsWithNilScenarioFailInsteadOfPanicking(t *testing.T) {
	w := EchoServer("echo").In("ns-server").On("cluster-1")
	curl := CurlClient("curl").In("ns-client").On("cluster-1")
	if _, err := Deploy(nil, w); err == nil {
		t.Error("Deploy(nil): want error")
	}
	if _, err := EnsureNamespace(nil, "cluster-1", "ns-server"); err == nil {
		t.Error("EnsureNamespace(nil): want error")
	}
	if _, err := Find(nil, "echo"); err == nil {
		t.Error("Find(nil): want error")
	}
	if err := Check(t.Context(), nil, From(curl).GET(w, "/get").Expect(200)); err == nil {
		t.Error("Check(nil): want error")
	}
}

func TestNamespaceSuffixIsUniquePerScenario(t *testing.T) {
	cs := testClusters(t)
	a := NewScenario(t.Context(), cs, Options{})
	b := NewScenario(t.Context(), cs, Options{})
	t.Cleanup(func() {
		_ = a.Teardown(context.Background())
		_ = b.Teardown(context.Background())
	})
	if a.Namespace("ns-server") == b.Namespace("ns-server") {
		t.Error("two scenarios share a namespace name")
	}
	if got := a.Namespace("ns-server"); got != "ns-server-"+a.Suffix() || len(a.Suffix()) != 8 {
		t.Errorf("Namespace = %q, suffix %q", got, a.Suffix())
	}
}

func TestDeployDuplicateAndFind(t *testing.T) {
	sc, cl := fakeSc(t)
	echo := EchoServer("echo").In("ns-server")
	if err := cl.Create(t.Context(), readyPodObj(sc, echo, "echo-1")); err != nil {
		t.Fatal(err)
	}
	res, err := Deploy(sc, echo)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Deploy(sc, CurlClient("echo").In("ns-client")); err == nil ||
		!strings.Contains(err.Error(), "already started") {
		t.Errorf("duplicate name: got %v", err)
	}
	if _, err := Deploy(sc, EchoServer("bad")); err == nil {
		t.Error("invalid workload: want error")
	}
	found, err := Find(sc, "echo")
	if err != nil || found != res {
		t.Fatalf("Find(echo) = %v, %v; want %v", found, err, res)
	}
	got, err := found.Result(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.Cluster() != "cluster-1" {
		t.Errorf("cluster = %q, want default filled in", got.Cluster())
	}
	_, err = Find(sc, "nope")
	wantMissing := `workload "nope" is not in this scenario: no earlier step started "deploy nope"`
	if !errors.Is(err, scenario.ErrNotFound) || err.Error() != wantMissing {
		t.Errorf("Find missing = %v, want %q wrapping ErrNotFound", err, wantMissing)
	}
}

func TestDeployIsSafeInParallel(t *testing.T) {
	sc, cl := fakeSc(t)
	echo := EchoServer("echo").In("ns")
	if err := cl.Create(t.Context(), readyPodObj(sc, echo, "echo-1")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			_, err := Deploy(sc, echo)
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	won := 0
	for err := range errs {
		if err == nil {
			won++
		}
	}
	if won != 1 {
		t.Errorf("%d deploys succeeded, want 1", won)
	}
}

func TestDeployObjects(t *testing.T) {
	cs := testClusters(t)
	sc := NewScenario(
		t.Context(),
		cs,
		Options{Scenario: scenario.Options{Timeout: time.Minute}, RunID: "ci-99"},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	cl, err := cs.Get("cluster-1")
	if err != nil {
		t.Fatal(err)
	}
	echo := EchoServer("echo").In("ns-server")
	if err := cl.Create(t.Context(), readyPodObj(sc, echo, "echo-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := Deploy(sc, echo); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	ns := sc.Namespace("ns-server")
	ctx := t.Context()

	var gotNS corev1.Namespace
	if err := cl.Get(ctx, client.ObjectKey{Name: ns}, &gotNS); err != nil {
		t.Fatal(err)
	}
	if gotNS.Labels["istio-injection"] != "enabled" || gotNS.Labels["mesh.lab/run"] != "ci-99" {
		t.Errorf("namespace labels = %v", gotNS.Labels)
	}
	var sa corev1.ServiceAccount
	if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: "echo"}, &sa); err != nil {
		t.Fatalf("service account: %v", err)
	}
	var dep appsv1.Deployment
	if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: "echo"}, &dep); err != nil {
		t.Fatalf("deployment: %v", err)
	}
	pod := dep.Spec.Template
	c := pod.Spec.Containers[0]
	for field, ok := range map[string]bool{
		"replicas":        *dep.Spec.Replicas == 1,
		"selector":        dep.Spec.Selector.MatchLabels["app"] == "echo",
		"pod label":       pod.Labels["app"] == "echo",
		"service account": pod.Spec.ServiceAccountName == "echo",
		"container name":  c.Name == "echo",
		"image":           c.Image == echoImage,
		"port":            len(c.Ports) == 1 && c.Ports[0].ContainerPort == 8080,
		"command":         len(c.Command) == 0,
	} {
		if !ok {
			t.Errorf("deployment %s does not match the hand-applied manifest", field)
		}
	}
	var svc corev1.Service
	if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: "echo"}, &svc); err != nil {
		t.Fatalf("service: %v", err)
	}
	p := svc.Spec.Ports[0]
	if p.Name != "http" || p.Port != 8000 || p.TargetPort.IntValue() != 8080 ||
		svc.Spec.Selector["app"] != "echo" {
		t.Errorf("service = %+v", svc.Spec)
	}
}

func TestDeployCurlClientHasNoService(t *testing.T) {
	sc, cl := fakeSc(t)
	curl := CurlClient("curl").In("ns-client")
	if err := cl.Create(t.Context(), readyPodObj(sc, curl, "curl-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := Deploy(sc, curl); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	ns := sc.Namespace("ns-client")
	var dep appsv1.Deployment
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "curl"}, &dep); err != nil {
		t.Fatal(err)
	}
	c := dep.Spec.Template.Spec.Containers[0]
	if c.Name != "curl" || c.Image != curlImage ||
		!slices.Equal(c.Command, []string{"/bin/sleep", "infinity"}) ||
		len(c.Ports) != 0 {
		t.Errorf("container = %+v", c)
	}
	var svcs corev1.ServiceList
	if err := cl.List(t.Context(), &svcs, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	if len(svcs.Items) != 0 {
		t.Errorf("want no Service, got %d", len(svcs.Items))
	}
}

func TestApplyUpdatesExistingObjects(t *testing.T) {
	sc, cl := fakeSc(t)
	echo := EchoServer("echo").In("ns-server")
	ns := sc.Namespace("ns-server")
	if err := applyWorkload(t.Context(), sc.Logger(), cl, ns, echo); err != nil {
		t.Fatal(err)
	}
	if err := applyWorkload(
		t.Context(), sc.Logger(), cl, ns, echo.Replicas(3).Port(9000, 8080),
	); err != nil {
		t.Fatal(err)
	}
	var dep appsv1.Deployment
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &dep); err != nil {
		t.Fatal(err)
	}
	var svc corev1.Service
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc); err != nil {
		t.Fatal(err)
	}
	if *dep.Spec.Replicas != 3 || svc.Spec.Ports[0].Port != 9000 {
		t.Errorf(
			"replicas %d, service port %d: update did not apply",
			*dep.Spec.Replicas,
			svc.Spec.Ports[0].Port,
		)
	}
}

func TestEnsureNamespaceAcceptsExistingNamespaceAndDeletesOnce(t *testing.T) {
	sc, cl := fakeSc(t)
	existing := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: sc.Namespace("ns-server")}}
	if err := cl.Create(t.Context(), existing); err != nil {
		t.Fatal(err)
	}
	r1, err := EnsureNamespace(sc, "cluster-1", "ns-server")
	if err != nil {
		t.Fatal(err)
	}
	r2, err := EnsureNamespace(sc, "cluster-1", "ns-server")
	if err != nil {
		t.Fatal(err)
	}
	if r1 != r2 {
		t.Fatal("EnsureNamespace did not reuse the existing GoOnce result")
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	err = cl.Get(
		t.Context(),
		client.ObjectKey{Name: sc.Namespace("ns-server")},
		&corev1.Namespace{},
	)
	if !apierrors.IsNotFound(err) {
		t.Errorf("namespace: want NotFound after Teardown, got %v", err)
	}
	var cleanups []string
	for _, l := range sc.Report().Lines {
		if l.Kind == "cleanup" {
			cleanups = append(cleanups, l.Name)
		}
	}
	if want := []string{"delete namespace ns-server (cluster-1)"}; !slices.Equal(cleanups, want) {
		t.Errorf("cleanups = %v, want %v", cleanups, want)
	}
}

func TestTeardownWithoutCleanupsNeedsNoClusters(t *testing.T) {
	if err := NewScenario(t.Context(), nil, Options{}).Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// readyPodObj builds a pod of w that is Running, Ready and has a ready sidecar.
func readyPodObj(sc *Scenario, w Workload, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: sc.Namespace(w.ns),
			Labels:    w.Labels(),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: w.Container(), Ready: true},
				{Name: "istio-proxy", Ready: true},
			},
		},
	}
}

func TestRevisionLabelsTheNamespace(t *testing.T) {
	sc, cl := fakeSc(t)
	echo := EchoServer("echo").In("ns-server").Revision("stable").ReadyWithin(time.Millisecond)
	if _, err := Deploy(sc, echo); err != nil {
		t.Fatal(err)
	}
	_ = sc.Wait(t.Context()) // no ready pods on the fake cluster; the namespace is what counts
	var ns corev1.Namespace
	if err := cl.Get(t.Context(), client.ObjectKey{Name: sc.Namespace("ns-server")}, &ns); err != nil {
		t.Fatal(err)
	}
	if ns.Labels["istio.io/rev"] != "stable" || ns.Labels["istio-injection"] != "" {
		t.Errorf("namespace labels = %v, want istio.io/rev=stable only", ns.Labels)
	}
}

func TestFirstUseFixesTheNamespaceRevision(t *testing.T) {
	for _, tc := range []struct {
		name         string
		first, later string
		want         string // empty means the later use passes
	}{
		{"same", "stable", "stable", ""},
		{"later empty", "stable", "", ""},
		{"different", "stable", "canary", `already uses revision "stable"; got "canary"`},
		{"first had none", "", "stable", "was first used without a revision"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc, _ := fakeSc(t)
			if _, err := Deploy(sc, CurlClient("a").In("ns").Revision(tc.first)); err != nil {
				t.Fatal(err)
			}
			_, err := Deploy(sc, CurlClient("b").In("ns").Revision(tc.later))
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("want pass, got %v", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("want error with %q, got %v", tc.want, err)
			}
		})
	}
}

func TestObjectFirstFixesNoRevision(t *testing.T) {
	sc, _ := objectScenario(t, staticTestMapper(), "", "", nil)
	doc := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x, namespace: ns}\n")
	if err := CreateObject(sc, doc); err != nil {
		t.Fatal(err)
	}
	_, err := Deploy(sc, CurlClient("a").In("ns").Revision("stable"))
	if err == nil || !strings.Contains(err.Error(), "was first used without a revision") {
		t.Fatalf("err = %v, want the first use to have fixed no revision", err)
	}
}

func TestRealNamespaceNameFails(t *testing.T) {
	sc, _ := fakeSc(t)
	w := CurlClient("a").In(sc.Namespace("ns"))
	for name, err := range map[string]error{
		"ValidateWorkloads": ValidateWorkloads(sc, w),
		"Deploy":            func() error { _, err := Deploy(sc, w); return err }(),
	} {
		if err == nil || !strings.Contains(err.Error(), `is a real name; write "ns"`) {
			t.Errorf("%s err = %v, want the real name refused", name, err)
		}
	}
}
