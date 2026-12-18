package controlplane

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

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

func newExposeFixture(t *testing.T, runID string) (*mesh.Scenario, client.Client) {
	t.Helper()
	cs := testClusters(t, meshConfigMapObj(goodMesh))
	sc := mesh.NewScenario(
		t.Context(),
		cs,
		mesh.Options{Scenario: scenario.Options{Timeout: time.Minute}, RunID: runID},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	cl, err := cs.Get("cluster-1")
	if err != nil {
		t.Fatal(err)
	}
	echo := mesh.EchoServer("echo").In("ns-server")
	if err := cl.Create(t.Context(), readyPodObj(sc, echo, "echo-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, echo); err != nil {
		t.Fatal(err)
	}
	return sc, cl
}

func TestExposeWritesObjectsAnnotationAndLabels(t *testing.T) {
	sc, cl := newExposeFixture(t, "ci-42")
	if err := Expose(sc, "echo", "echo.example.com"); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatalf("%v\n%s", err, sc.Report())
	}

	ns := sc.Namespace("ns-server")
	resName := objects.GatewayResourceName("echo", "echo.example.com")

	var svc corev1.Service
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc); err != nil {
		t.Fatalf("Service: %v", err)
	}
	if got := svc.Annotations[objects.ExportToAnnotation]; got != ".,istio-ingress" {
		t.Errorf("Service exportTo annotation = %q, want %q", got, ".,istio-ingress")
	}

	var gw networkingv1.Gateway
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: resName}, &gw); err != nil {
		t.Fatalf("Gateway: %v", err)
	}
	if gw.Labels["mesh.lab/run"] != "ci-42" {
		t.Errorf("Gateway labels = %v, want mesh.lab/run=ci-42", gw.Labels)
	}
	diffProto(t, "Gateway", &networkingapi.Gateway{
		Selector: map[string]string{"istio": "ingress"},
		Servers: []*networkingapi.Server{{
			Port:  &networkingapi.Port{Number: 80, Name: "http", Protocol: "HTTP"},
			Hosts: []string{"./echo.example.com"},
		}},
	}, &gw.Spec)

	var vs networkingv1.VirtualService
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: resName}, &vs); err != nil {
		t.Fatalf("VirtualService: %v", err)
	}
	if vs.Labels["mesh.lab/run"] != "ci-42" {
		t.Errorf("VirtualService labels = %v, want mesh.lab/run=ci-42", vs.Labels)
	}
	diffProto(t, "VirtualService", &networkingapi.VirtualService{
		Hosts:    []string{"echo.example.com"},
		Gateways: []string{ns + "/" + resName},
		ExportTo: []string{".", "istio-ingress"},
		Http: []*networkingapi.HTTPRoute{{
			Route: []*networkingapi.HTTPRouteDestination{{
				Destination: &networkingapi.Destination{
					Host: "echo." + ns + ".svc.cluster.local",
					Port: &networkingapi.PortSelector{Number: 8000},
				},
			}},
		}},
	}, &vs.Spec)

	var pol securityv1.AuthorizationPolicy
	if err := cl.Get(
		t.Context(), client.ObjectKey{Namespace: ns, Name: resName}, &pol,
	); err != nil {
		t.Fatalf("AuthorizationPolicy: %v", err)
	}
	if pol.Labels["mesh.lab/run"] != "ci-42" {
		t.Errorf("AuthorizationPolicy labels = %v, want mesh.lab/run=ci-42", pol.Labels)
	}
	diffProto(t, "AuthorizationPolicy", &securityapi.AuthorizationPolicy{
		Selector: &typev1beta1.WorkloadSelector{MatchLabels: map[string]string{"app": "echo"}},
		Action:   securityapi.AuthorizationPolicy_ALLOW,
		Rules: []*securityapi.Rule{{From: []*securityapi.Rule_From{{
			Source: &securityapi.Source{
				Principals: []string{"cluster.local/ns/istio-ingress/sa/istio-ingress"},
			},
		}}}},
	}, &pol.Spec)

	// No ServiceEntry or WorkloadEntry should be written by Expose.
	var seList networkingv1.ServiceEntryList
	if err := cl.List(t.Context(), &seList, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	if len(seList.Items) != 0 {
		t.Errorf("Expose wrote %d ServiceEntries, want 0", len(seList.Items))
	}
}

func TestExposeOmitsRunLabelWhenRunIDEmpty(t *testing.T) {
	sc, cl := newExposeFixture(t, "")
	if err := Expose(sc, "echo", "echo.example.com"); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	ns := sc.Namespace("ns-server")
	resName := objects.GatewayResourceName("echo", "echo.example.com")
	for what, obj := range map[string]client.Object{
		"Gateway":             &networkingv1.Gateway{},
		"VirtualService":      &networkingv1.VirtualService{},
		"AuthorizationPolicy": &securityv1.AuthorizationPolicy{},
	} {
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: resName}, obj,
		); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if _, has := obj.GetLabels()["mesh.lab/run"]; has {
			t.Errorf("%s has mesh.lab/run when runID is empty: %v", what, obj.GetLabels())
		}
	}
}

func TestExposeCleanupUndoesAllAndRestoresAnnotation(t *testing.T) {
	t.Run("removes annotation added by Expose", func(t *testing.T) {
		sc, cl := newExposeFixture(t, "ci-1")
		if err := Expose(sc, "echo", "echo.example.com"); err != nil {
			t.Fatal(err)
		}
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := sc.Teardown(t.Context()); err != nil {
			t.Fatal(err)
		}

		ns := sc.Namespace("ns-server")
		resName := objects.GatewayResourceName("echo", "echo.example.com")
		for what, obj := range map[string]client.Object{
			"Gateway":             &networkingv1.Gateway{},
			"VirtualService":      &networkingv1.VirtualService{},
			"AuthorizationPolicy": &securityv1.AuthorizationPolicy{},
		} {
			err := cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: resName}, obj)
			if !apierrors.IsNotFound(err) {
				t.Errorf("%s: want NotFound after Teardown, got %v", what, err)
			}
		}

		var svc corev1.Service
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		if _, ok := svc.Annotations[objects.ExportToAnnotation]; ok {
			t.Errorf("exportTo annotation remained after Teardown: %v", svc.Annotations)
		}

		var cleanups []string
		for _, l := range sc.Report().Lines {
			if l.Kind == "cleanup" {
				cleanups = append(cleanups, l.Name)
			}
		}
		if want := []string{
			"unexpose echo at echo.example.com",
			"delete namespace ns-server (cluster-1)",
		}; !slices.Equal(cleanups, want) {
			t.Errorf("cleanups = %v, want %v", cleanups, want)
		}
	})

	t.Run("keeps entries added by another writer when cleaning up", func(t *testing.T) {
		sc, cl := newExposeFixture(t, "")
		if err := Expose(sc, "echo", "echo.example.com"); err != nil {
			t.Fatal(err)
		}
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		ns := sc.Namespace("ns-server")
		var svc corev1.Service
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		svc.Annotations[objects.ExportToAnnotation] = ".,istio-ingress,ns-extra"
		if err := cl.Update(t.Context(), &svc); err != nil {
			t.Fatal(err)
		}

		if err := sc.Teardown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		if got := svc.Annotations[objects.ExportToAnnotation]; got != "ns-extra" {
			t.Errorf("exportTo after Teardown = %q, want ns-extra", got)
		}
	})

	t.Run("merges and restores prior exportTo value", func(t *testing.T) {
		sc, cl := newExposeFixture(t, "")
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		ns := sc.Namespace("ns-server")
		var svc corev1.Service
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		svc.Annotations = map[string]string{objects.ExportToAnnotation: ".,ns-other"}
		if err := cl.Update(t.Context(), &svc); err != nil {
			t.Fatal(err)
		}

		if err := Expose(sc, "echo", "echo.example.com"); err != nil {
			t.Fatal(err)
		}
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		if got := svc.Annotations[objects.ExportToAnnotation]; got != ".,ns-other,istio-ingress" {
			t.Fatalf("merged exportTo = %q, want %q", got, ".,ns-other,istio-ingress")
		}

		if err := sc.Teardown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		if got := svc.Annotations[objects.ExportToAnnotation]; got != ".,ns-other" {
			t.Errorf("restored exportTo = %q, want %q", got, ".,ns-other")
		}
	})

	t.Run("leaves wildcard exportTo untouched", func(t *testing.T) {
		sc, cl := newExposeFixture(t, "")
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		ns := sc.Namespace("ns-server")
		var svc corev1.Service
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		svc.Annotations = map[string]string{objects.ExportToAnnotation: "*"}
		if err := cl.Update(t.Context(), &svc); err != nil {
			t.Fatal(err)
		}

		if err := Expose(sc, "echo", "echo.example.com"); err != nil {
			t.Fatal(err)
		}
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		if got := svc.Annotations[objects.ExportToAnnotation]; got != "*" {
			t.Errorf("wildcard exportTo changed to %q, want *", got)
		}
		if err := sc.Teardown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(
			t.Context(), client.ObjectKey{Namespace: ns, Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		if got := svc.Annotations[objects.ExportToAnnotation]; got != "*" {
			t.Errorf("wildcard exportTo after Teardown = %q, want *", got)
		}
	})

	t.Run("records exportTo change only after conflict retry succeeds", func(t *testing.T) {
		base := fakeClient(t, meshConfigMapObj(goodMesh))
		conflicts := 0
		cl := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
			Update: func(
				ctx context.Context,
				c client.WithWatch,
				obj client.Object,
				opts ...client.UpdateOption,
			) error {
				if svc, ok := obj.(*corev1.Service); ok && conflicts == 0 {
					conflicts++
					// Simulate another writer setting .,ns-other before our update landed.
					var live corev1.Service
					if err := c.Get(ctx, client.ObjectKeyFromObject(svc), &live); err != nil {
						return err
					}
					live.Annotations = map[string]string{objects.ExportToAnnotation: ".,ns-other"}
					if err := c.Update(ctx, &live); err != nil {
						return err
					}
					return apierrors.NewConflict(
						schema.GroupResource{Resource: "services"},
						svc.Name,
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
		if err := base.Create(t.Context(), readyPodObj(sc, echo, "echo-1")); err != nil {
			t.Fatal(err)
		}
		if _, err := mesh.Deploy(sc, echo); err != nil {
			t.Fatal(err)
		}
		if err := Expose(sc, "echo", "echo.example.com"); err != nil {
			t.Fatal(err)
		}
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := sc.Teardown(t.Context()); err != nil {
			t.Fatal(err)
		}

		var svc corev1.Service
		if err := base.Get(
			t.Context(), client.ObjectKey{Namespace: sc.Namespace("ns-server"), Name: "echo"}, &svc,
		); err != nil {
			t.Fatal(err)
		}
		if got := svc.Annotations[objects.ExportToAnnotation]; got != ".,ns-other" {
			t.Errorf("exportTo after conflict retry + Teardown = %q, want .,ns-other", got)
		}
	})

	t.Run("unexpose ignores not found", func(t *testing.T) {
		cl := fakeClient(t)
		resName := objects.GatewayResourceName("echo", "echo.example.com")
		if err := unexpose(
			t.Context(), cl, "ns-missing", "echo", resName,
			true, []string{".", "istio-ingress"},
		); err != nil {
			t.Fatalf("unexpose with nothing present: %v", err)
		}
	})
}

func TestExposeErrors(t *testing.T) {
	if err := Expose(nil, "echo", "echo.example.com"); err == nil {
		t.Error("Expose(nil): want error")
	}

	sc, cl := fakeSc(t, meshConfigMapObj(goodMesh))
	curl := mesh.CurlClient("curl").In("ns-client")
	if err := cl.Create(t.Context(), readyPodObj(sc, curl, "curl-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, curl); err != nil {
		t.Fatal(err)
	}

	err := Expose(sc, "missing", "echo.example.com")
	wantMissing := `workload "missing" is not in this scenario: ` +
		`no earlier step started "deploy missing"`
	if !errors.Is(err, scenario.ErrNotFound) || err.Error() != wantMissing {
		t.Errorf("Expose missing workload = %v, want %q", err, wantMissing)
	}

	if err := Expose(sc, "curl", "echo.example.com"); err == nil ||
		!strings.Contains(err.Error(), "no service port") {
		t.Errorf("Expose workload without service port = %v, want no service port", err)
	}

	for name, host := range map[string]string{
		"empty":     "",
		"scheme":    "http://echo.example.com",
		"port":      "echo.example.com:80",
		"path":      "echo.example.com/get",
		"uppercase": "Echo.example.com",
	} {
		if err := Expose(sc, "curl", host); err == nil {
			t.Errorf("Expose bad host %s (%q): want error", name, host)
		}
	}
}

func TestExposeLabGuard(t *testing.T) {
	wantMsg := `cluster "shared" is not a lab cluster: ` +
		`the control-plane stand-in writes mesh policy ` +
		`and runs only on clusters marked "lab: true" in clusters.yaml`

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

	echoShared := mesh.EchoServer("echo-shared").In("ns-server").On("shared")
	echoLab := mesh.EchoServer("echo-lab").In("ns-server").On("lab")
	if err := sharedCl.Create(t.Context(), readyPodObj(sc, echoShared, "echo-1")); err != nil {
		t.Fatal(err)
	}
	if err := labCl.Create(t.Context(), readyPodObj(sc, echoLab, "echo-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, echoShared); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, echoLab); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}

	beforeLab, beforeShared := labWrites, sharedWrites
	err = Expose(sc, "echo-shared", "echo.example.com")
	if err == nil || err.Error() != wantMsg {
		t.Fatalf("Expose on non-lab = %v, want %q", err, wantMsg)
	}
	if labWrites != beforeLab || sharedWrites != beforeShared {
		t.Errorf(
			"writes occurred on refusal: lab +%d, shared +%d",
			labWrites-beforeLab, sharedWrites-beforeShared,
		)
	}

	if err := Expose(sc, "echo-lab", "echo.example.com"); err != nil {
		t.Fatalf("Expose on lab cluster failed: %v", err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatalf("Wait after lab Expose: %v", err)
	}
}
