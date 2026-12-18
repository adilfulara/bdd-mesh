package steps

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	networkingv1 "istio.io/client-go/pkg/apis/networking/v1"
	securityv1 "istio.io/client-go/pkg/apis/security/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme,
		networkingv1.AddToScheme,
		securityv1.AddToScheme,
	} {
		if err := add(s); err != nil {
			t.Fatalf("build scheme: %v", err)
		}
	}
	return s
}

// fakeScenario is a scenario on one fake cluster named cluster-1.
func fakeScenario(t *testing.T) (*mesh.Scenario, client.Client) {
	t.Helper()
	meshCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "istio-system", Name: "istio"},
		Data:       map[string]string{"mesh": "trustDomain: cluster.local\n"},
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(meshCM).Build()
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
	return sc, cl
}

func TestStepsRegisterTheirCleanups(t *testing.T) {
	sc, cl := fakeScenario(t)
	echo := mesh.EchoServer("echo").In("ns-server")
	curl := mesh.CurlClient("curl").In("ns-client")
	other := mesh.CurlClient("curl-other").In("ns-client")

	echoPod := readyPod(sc, echo)
	echoPod.Status.PodIP = "10.244.0.6"
	for _, pod := range []*corev1.Pod{echoPod, readyPod(sc, curl), readyPod(sc, other)} {
		if err := cl.Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
	}

	ctx := mesh.WithScenario(t.Context(), sc)
	tbl := makeTable(t, []string{"name", "role", "namespace"},
		[]string{"echo", "echo", "ns-server"},
		[]string{"curl", "curl", "ns-client"},
		[]string{"curl-other", "curl", "ns-client"},
	)
	if _, err := theWorkloads(ctx, tbl, DefaultConfig().Timeouts); err != nil {
		t.Fatal(err)
	}
	if _, err := approve(ctx, "curl", "echo"); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}

	kept := sc.StopAndKeep(t.Context())
	slices.Sort(kept)
	want := []string{
		"delete namespace ns-client (cluster-1)",
		"delete namespace ns-server (cluster-1)",
		"revoke curl -> echo",
	}
	if d := cmp.Diff(want, kept); d != "" {
		t.Errorf("registered cleanups (-want +got):\n%s", d)
	}
}

func TestRejectedWorkloadRowRegistersNothing(t *testing.T) {
	// A bad second row fails the table before the good first row starts any work.
	header := []string{"name", "role", "namespace", "revision"}
	for name, bad := range map[string][]string{
		"unknown role":      {"x", "nope", "ns", ""},
		"invalid name":      {"Bad_Name", "curl", "ns", ""},
		"duplicate name":    {"ok", "curl", "ns", ""},
		"revision conflict": {"x", "curl", "ns", "canary"},
		"unknown variable":  {"x", "curl", "ns", "$nope"},
	} {
		t.Run(name, func(t *testing.T) {
			sc, _ := fakeScenario(t)
			tbl := makeTable(t, header, []string{"ok", "curl", "ns", "stable"}, bad)
			ctx := mesh.WithScenario(t.Context(), sc)
			if _, err := theWorkloads(ctx, tbl, DefaultConfig().Timeouts); err == nil {
				t.Fatal("want an error")
			}
			if got := sc.StopAndKeep(t.Context()); len(got) != 0 {
				t.Errorf("cleanups = %v, want none", got)
			}
		})
	}
}
