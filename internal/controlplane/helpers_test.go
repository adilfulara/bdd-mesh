package controlplane

import (
	"context"
	"testing"
	"time"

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

// fakeClient returns a client on an empty fake cluster that holds objs.
func fakeClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).Build()
}

// testClusters builds a registry of one lab cluster, cluster-1, on a fake client.
func testClusters(t *testing.T, objs ...client.Object) *mesh.Clusters {
	t.Helper()
	cs, err := mesh.NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": fakeClient(t, objs...)},
		mesh.WithLab("cluster-1"),
	)
	if err != nil {
		t.Fatalf("NewClusters: %v", err)
	}
	return cs
}

// fakeSc returns a scenario on one fake cluster named cluster-1, and that cluster's client.
func fakeSc(t *testing.T, objs ...client.Object) (*mesh.Scenario, client.Client) {
	t.Helper()
	cs := testClusters(t, objs...)
	sc := mesh.NewScenario(
		t.Context(),
		cs,
		mesh.Options{Scenario: scenario.Options{Timeout: time.Minute}},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	cl, err := cs.Get("cluster-1")
	if err != nil {
		t.Fatal(err)
	}
	return sc, cl
}

// readyPodObj builds a pod of w that is Running, Ready and has a ready sidecar.
func readyPodObj(sc *mesh.Scenario, w mesh.Workload, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: sc.Namespace(w.Namespace()),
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
