package controlplane

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	networkingapi "istio.io/api/networking/v1alpha3"
	securityapi "istio.io/api/security/v1beta1"
	typev1beta1 "istio.io/api/type/v1beta1"
	networkingv1 "istio.io/client-go/pkg/apis/networking/v1"
	securityv1 "istio.io/client-go/pkg/apis/security/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/adilfulara/bdd-mesh/internal/objects"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// approveFixture is a scenario with echo (server) and curl (client) deployed on a fake cluster.
type approveFixture struct {
	sc         *mesh.Scenario
	cl         client.Client
	echo, curl mesh.Workload
}

func newApproveFixture(t *testing.T) approveFixture {
	t.Helper()
	return newApproveFixtureWithMesh(t, goodMesh)
}

// newApproveFixtureWithMesh sets the mesh config of the fake cluster to meshYAML and deploys
// echo and curl with Ready pods.
func newApproveFixtureWithMesh(t *testing.T, meshYAML string) approveFixture {
	t.Helper()
	sc, cl := fakeSc(t, meshConfigMapObj(meshYAML))
	echo := mesh.EchoServer("echo").In("ns-server")
	curl := mesh.CurlClient("curl").In("ns-client")
	echoPod := readyPodObj(sc, echo, "echo-1")
	echoPod.Labels["security.istio.io/tlsMode"] = "istio"
	echoPod.Status.PodIP = "10.244.0.6"
	if err := cl.Create(t.Context(), echoPod); err != nil {
		t.Fatal(err)
	}
	if err := cl.Create(t.Context(), readyPodObj(sc, curl, "curl-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, echo); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, curl); err != nil {
		t.Fatal(err)
	}
	echo, _ = sc.Workload("echo")
	curl, _ = sc.Workload("curl")
	return approveFixture{sc: sc, cl: cl, echo: echo, curl: curl}
}

func diffProto(t *testing.T, what string, want, got any) {
	t.Helper()
	if d := cmp.Diff(want, got, protocmp.Transform()); d != "" {
		t.Errorf("%s mismatch (-want +got):\n%s", what, d)
	}
}

func (f approveFixture) serviceEntry(t *testing.T) *networkingv1.ServiceEntry {
	t.Helper()
	se := &networkingv1.ServiceEntry{}
	key := client.ObjectKey{Namespace: f.sc.Namespace("ns-server"), Name: "echo"}
	if err := f.cl.Get(t.Context(), key, se); err != nil {
		t.Fatalf("ServiceEntry: %v", err)
	}
	return se
}

func (f approveFixture) policy(t *testing.T) *securityv1.AuthorizationPolicy {
	t.Helper()
	var ap securityv1.AuthorizationPolicy
	key := client.ObjectKey{Namespace: f.sc.Namespace("ns-server"), Name: "allow-curl-to-echo"}
	if err := f.cl.Get(t.Context(), key, &ap); err != nil {
		t.Fatal(err)
	}
	return &ap
}

func TestApproveWritesExportAndPolicy(t *testing.T) {
	f := newApproveFixture(t)
	if err := Approve(f.sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Wait(t.Context()); err != nil {
		t.Fatalf("%v\n%s", err, f.sc.Report())
	}
	serverNS, clientNS := f.sc.Namespace("ns-server"), f.sc.Namespace("ns-client")

	se := f.serviceEntry(t)
	diffProto(t, "ServiceEntry", &networkingapi.ServiceEntry{
		Hosts:      []string{"echo." + serverNS + ".svc.cluster.local"},
		ExportTo:   []string{clientNS},
		Location:   networkingapi.ServiceEntry_MESH_INTERNAL,
		Resolution: networkingapi.ServiceEntry_STATIC,
		Ports: []*networkingapi.ServicePort{
			{Name: "http-mesh", Number: 8000, Protocol: "HTTP"},
		},
		WorkloadSelector: &networkingapi.WorkloadSelector{
			Labels: map[string]string{"mesh.lab/export": "echo"},
		},
	}, &se.Spec)

	var we networkingv1.WorkloadEntry
	if err := f.cl.Get(
		t.Context(), client.ObjectKey{Namespace: serverNS, Name: "echo"}, &we,
	); err != nil {
		t.Fatalf("WorkloadEntry: %v", err)
	}
	diffProto(t, "WorkloadEntry", &networkingapi.WorkloadEntry{
		Address: "10.244.0.6",
		Labels: map[string]string{
			"app":                       "echo",
			"security.istio.io/tlsMode": "istio",
			"mesh.lab/export":           "echo",
		},
		ServiceAccount: "echo",
		Ports:          map[string]uint32{"http-mesh": 8080},
	}, &we.Spec)

	diffProto(t, "AuthorizationPolicy", &securityapi.AuthorizationPolicy{
		Selector: &typev1beta1.WorkloadSelector{MatchLabels: map[string]string{"app": "echo"}},
		Action:   securityapi.AuthorizationPolicy_ALLOW,
		Rules: []*securityapi.Rule{{From: []*securityapi.Rule_From{{
			Source: &securityapi.Source{
				Principals: []string{
					"cluster.local/ns/" + clientNS + "/sa/curl",
				},
			},
		}}}},
	}, &f.policy(t).Spec)
}

func TestTeardownRevokesWhatApproveCreated(t *testing.T) {
	f := newApproveFixture(t)
	if err := Approve(f.sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	ns := f.sc.Namespace("ns-server")
	for what, obj := range map[string]client.Object{
		"ServiceEntry":        &networkingv1.ServiceEntry{},
		"WorkloadEntry":       &networkingv1.WorkloadEntry{},
		"AuthorizationPolicy": &securityv1.AuthorizationPolicy{},
	} {
		name := "echo"
		if what == "AuthorizationPolicy" {
			name = "allow-curl-to-echo"
		}
		err := f.cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, obj)
		if !apierrors.IsNotFound(err) {
			t.Errorf("%s: want NotFound after Teardown, got %v", what, err)
		}
	}
}

func TestRevokeWithNothingCreatedSucceeds(t *testing.T) {
	f := newApproveFixture(t)
	if err := revoke(t.Context(), f.sc, f.curl, f.echo); err != nil {
		t.Fatalf("revoke of nothing: %v", err)
	}
}

func TestApproveAcrossClustersCreatesServerNamespaceOnClientCluster(t *testing.T) {
	c1 := fakeClient(t, meshConfigMapObj(goodMesh))
	c2 := fakeClient(t, meshConfigMapObj(goodMesh))
	cs, err := mesh.NewClusters(
		"cluster-1",
		map[string]client.Client{
			"cluster-1": c1,
			"cluster-2": c2,
		},
		mesh.WithLab("cluster-1"),
		mesh.WithLab("cluster-2"),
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

	echo := mesh.EchoServer("echo").In("ns-server").On("cluster-1")
	curl := mesh.CurlClient("curl").In("ns-client").On("cluster-2")
	echoPod := readyPodObj(sc, echo, "echo-1")
	echoPod.Status.PodIP = "10.244.0.6"
	if err := c1.Create(t.Context(), echoPod); err != nil {
		t.Fatal(err)
	}
	if err := c2.Create(t.Context(), readyPodObj(sc, curl, "curl-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, echo); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, curl); err != nil {
		t.Fatal(err)
	}
	if err := Approve(sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	var got corev1.Namespace
	if err := c2.Get(t.Context(), client.ObjectKey{Name: sc.Namespace("ns-server")}, &got); err != nil {
		t.Fatalf("server namespace on cluster-2: %v", err)
	}
	if got.Labels["istio-injection"] != "enabled" {
		t.Errorf("namespace labels = %v, want injection on", got.Labels)
	}
}

func TestApproveSecondClientAddsNamespace(t *testing.T) {
	f := newApproveFixture(t)
	other := mesh.CurlClient("other").In("ns-other")
	if err := f.cl.Create(t.Context(), readyPodObj(f.sc, other, "other-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(f.sc, other); err != nil {
		t.Fatal(err)
	}
	if err := Approve(f.sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := Approve(f.sc, "other", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	se := f.serviceEntry(t)
	want := []string{f.sc.Namespace("ns-client"), f.sc.Namespace("ns-other")}
	slices.Sort(want)
	if d := cmp.Diff(want, se.Spec.ExportTo); d != "" {
		t.Errorf("exportTo (-want +got):\n%s", d)
	}
}

// An export for a client that the ServiceEntry already lists must not add it twice.
func TestExportKeepsOneEntryWhenClientIsListed(t *testing.T) {
	f := newApproveFixture(t)
	existing := objects.ServiceEntry(
		"echo", f.sc.Namespace("ns-server"), f.sc.Namespace("ns-client"), 8000,
	)
	if err := f.cl.Create(t.Context(), existing); err != nil {
		t.Fatal(err)
	}
	if err := Approve(f.sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := f.serviceEntry(t).Spec.ExportTo; len(got) != 1 {
		t.Errorf("exportTo = %v, want one entry", got)
	}
}

func TestExportRetriesOnConflict(t *testing.T) {
	base := fakeClient(t, meshConfigMapObj(goodMesh))
	conflicts := 0
	cl := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Update: func(
			ctx context.Context,
			c client.WithWatch,
			obj client.Object,
			opts ...client.UpdateOption,
		) error {
			if _, ok := obj.(*networkingv1.ServiceEntry); ok && conflicts < 2 {
				conflicts++
				return apierrors.NewConflict(
					schema.GroupResource{Group: "networking.istio.io", Resource: "serviceentries"},
					obj.GetName(),
					errors.New("injected"),
				)
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	cs, err := mesh.NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		mesh.WithLab("cluster-1"),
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

	echo := mesh.EchoServer("echo").In("ns-server")
	curl := mesh.CurlClient("curl").In("ns-client")
	other := mesh.CurlClient("other").In("ns-other")
	pod := readyPodObj(sc, echo, "echo-1")
	pod.Status.PodIP = "10.244.0.6"
	for _, p := range []*corev1.Pod{
		pod,
		readyPodObj(sc, curl, "curl-1"),
		readyPodObj(sc, other, "other-1"),
	} {
		if err := base.Create(t.Context(), p); err != nil {
			t.Fatal(err)
		}
	}
	for _, w := range []mesh.Workload{echo, curl, other} {
		if _, err := mesh.Deploy(sc, w); err != nil {
			t.Fatal(err)
		}
	}
	// First approval creates the ServiceEntry; second updates it and hits conflicts.
	if err := Approve(sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := Approve(sc, "other", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatalf("approve with conflicts: %v", err)
	}
	if conflicts != 2 {
		t.Errorf("conflicts injected = %d, want 2", conflicts)
	}
	var se networkingv1.ServiceEntry
	if err := base.Get(
		t.Context(), client.ObjectKey{Namespace: sc.Namespace("ns-server"), Name: "echo"}, &se,
	); err != nil {
		t.Fatal(err)
	}
	if len(se.Spec.ExportTo) != 2 {
		t.Errorf("exportTo = %v, want both namespaces after the retry", se.Spec.ExportTo)
	}
}

func TestAllowUsesTrustDomain(t *testing.T) {
	f := newApproveFixtureWithMesh(t, goodMesh+"trustDomain: lab.example\n")
	if err := Approve(f.sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := "lab.example/ns/" + f.sc.Namespace("ns-client") + "/sa/curl"
	if got := f.policy(t).Spec.Rules[0].From[0].Source.Principals; len(got) != 1 || got[0] != want {
		t.Errorf("principals = %v, want [%s]", got, want)
	}
}

// Allow must replace a policy that already exists, not fail on it.
func TestAllowIsAnUpsert(t *testing.T) {
	f := newApproveFixture(t)
	old := objects.AuthorizationPolicy(
		"curl",
		"echo",
		f.sc.Namespace("ns-server"),
		"old/principal",
	)
	if err := f.cl.Create(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	if err := Approve(f.sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Wait(t.Context()); err != nil {
		t.Fatalf("Approve over an existing policy: %v", err)
	}
	want := "cluster.local/ns/" + f.sc.Namespace("ns-client") + "/sa/curl"
	if got := f.policy(t).Spec.Rules[0].From[0].Source.Principals; len(got) != 1 || got[0] != want {
		t.Errorf("principals = %v, want [%s]", got, want)
	}
}

func TestApproveErrors(t *testing.T) {
	if err := Approve(nil, "curl", "echo"); err == nil {
		t.Error("Approve(nil): want error")
	}

	sc, cl := fakeSc(t, meshConfigMapObj(goodMesh))
	curl := mesh.CurlClient("curl").In("ns-client")
	if err := cl.Create(t.Context(), readyPodObj(sc, curl, "curl-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, curl); err != nil {
		t.Fatal(err)
	}

	err := Approve(sc, "curl", "missing")
	wantMissing := `workload "missing" is not in this scenario: no earlier step started "deploy missing"`
	if !errors.Is(err, scenario.ErrNotFound) || err.Error() != wantMissing {
		t.Errorf("Approve missing server = %v, want %q", err, wantMissing)
	}
	if err := Approve(sc, "curl", "curl"); err == nil ||
		!strings.Contains(err.Error(), "no service port") {
		t.Errorf("Approve server without service port = %v, want no service port", err)
	}
}

func TestApproveRevokeRunsBeforeNamespaceDeletion(t *testing.T) {
	f := newApproveFixture(t)
	if err := Approve(f.sc, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	var cleanups []string
	for _, l := range f.sc.Report().Lines {
		if l.Kind == "cleanup" {
			cleanups = append(cleanups, l.Name)
		}
	}
	if len(cleanups) != 3 || cleanups[0] != "revoke curl -> echo" {
		t.Fatalf("cleanups = %v, want revoke first before both namespace deletions", cleanups)
	}
}

func countingWriteClient(t *testing.T, writes *int, objs ...client.Object) client.Client {
	t.Helper()
	base := fakeClient(t, objs...)
	return interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Create: func(
			ctx context.Context,
			c client.WithWatch,
			obj client.Object,
			opts ...client.CreateOption,
		) error {
			*writes++
			return c.Create(ctx, obj, opts...)
		},
		Update: func(
			ctx context.Context,
			c client.WithWatch,
			obj client.Object,
			opts ...client.UpdateOption,
		) error {
			*writes++
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(
			ctx context.Context,
			c client.WithWatch,
			obj client.Object,
			patch client.Patch,
			opts ...client.PatchOption,
		) error {
			*writes++
			return c.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(
			ctx context.Context,
			c client.WithWatch,
			obj client.Object,
			opts ...client.DeleteOption,
		) error {
			*writes++
			return c.Delete(ctx, obj, opts...)
		},
	})
}

func TestApproveLabGuard(t *testing.T) {
	wantMsg := func(cluster string) string {
		return `cluster "` + cluster + `" is not a lab cluster: ` +
			`the control-plane stand-in writes mesh policy ` +
			`and runs only on clusters marked "lab: true" in clusters.yaml`
	}

	t.Run("mixed lab and non-lab refuses with zero writes", func(t *testing.T) {
		for _, tc := range []struct {
			name, clientCluster, serverCluster, bad string
		}{
			{"server not lab", "lab", "shared", "shared"},
			{"client not lab", "shared", "lab", "shared"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var labWrites, sharedWrites int
				labCl := countingWriteClient(t, &labWrites, meshConfigMapObj(goodMesh))
				sharedCl := countingWriteClient(t, &sharedWrites, meshConfigMapObj(goodMesh))
				cs, err := mesh.NewClusters(
					"lab",
					map[string]client.Client{"lab": labCl, "shared": sharedCl},
					mesh.WithLab("lab"),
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

				echo := mesh.EchoServer("echo").In("ns-server").On(tc.serverCluster)
				curl := mesh.CurlClient("curl").In("ns-client").On(tc.clientCluster)
				clients := map[string]client.Client{"lab": labCl, "shared": sharedCl}
				if err := clients[tc.serverCluster].Create(
					t.Context(), readyPodObj(sc, echo, "echo-1"),
				); err != nil {
					t.Fatal(err)
				}
				if err := clients[tc.clientCluster].Create(
					t.Context(), readyPodObj(sc, curl, "curl-1"),
				); err != nil {
					t.Fatal(err)
				}
				if _, err := mesh.Deploy(sc, echo); err != nil {
					t.Fatal(err)
				}
				if _, err := mesh.Deploy(sc, curl); err != nil {
					t.Fatal(err)
				}
				if err := sc.Wait(t.Context()); err != nil {
					t.Fatal(err)
				}

				beforeLab, beforeShared := labWrites, sharedWrites
				err = Approve(sc, "curl", "echo")
				if err == nil || err.Error() != wantMsg(tc.bad) {
					t.Fatalf("Approve error = %v, want %q", err, wantMsg(tc.bad))
				}
				if labWrites != beforeLab || sharedWrites != beforeShared {
					t.Errorf(
						"writes occurred on refusal: lab +%d, shared +%d",
						labWrites-beforeLab, sharedWrites-beforeShared,
					)
				}
			})
		}
	})

	t.Run("unknown cluster refused by mutating helpers with zero writes", func(t *testing.T) {
		var writes int
		cl := countingWriteClient(t, &writes, meshConfigMapObj(goodMesh))
		cs, err := mesh.NewClusters(
			"lab",
			map[string]client.Client{"lab": cl},
			mesh.WithLab("lab"),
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

		known := mesh.CurlClient("curl").In("ns-client").On("lab")
		unknown := mesh.EchoServer("echo").In("ns-server").On("ghost")

		if err := allowCall(t.Context(), sc, known, unknown, "ns-s", "ns-c"); err == nil ||
			err.Error() != wantMsg("ghost") {
			t.Errorf("allowCall(unknown) = %v, want %q", err, wantMsg("ghost"))
		}
		if err := revoke(t.Context(), sc, known, unknown); err == nil ||
			err.Error() != wantMsg("ghost") {
			t.Errorf("revoke(unknown) = %v, want %q", err, wantMsg("ghost"))
		}
		if err := makeReachable(t.Context(), sc, unknown, nil, "ns-s", "ns-c"); err == nil ||
			err.Error() != wantMsg("ghost") {
			t.Errorf("makeReachable(unknown) = %v, want %q", err, wantMsg("ghost"))
		}
		if writes != 0 {
			t.Errorf("writes = %d, want 0", writes)
		}
	})
}
