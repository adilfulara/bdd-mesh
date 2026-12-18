package kube

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

var labels = map[string]string{"app": "echo"}

func fakeClient(objs ...client.Object) client.Client {
	return fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(objs...).Build()
}

// readyPodObj builds a pod that is Running, Ready and has a ready sidecar.
func readyPodObj(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Labels: labels},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "echo", Ready: true},
				{Name: proxyContainer, Ready: true},
			},
		},
	}
}

func TestPodReadyNeedsSidecar(t *testing.T) {
	pod := readyPodObj("p")
	if !PodReady(pod) {
		t.Fatal("want ready")
	}
	pod.Status.ContainerStatuses = pod.Status.ContainerStatuses[:1] // no sidecar
	if PodReady(pod) {
		t.Error("pod without istio-proxy: want not ready")
	}
	if got := podProblem(pod); got != "no istio-proxy container" {
		t.Errorf("problem = %q", got)
	}
	pod.Status.ContainerStatuses = append(
		pod.Status.ContainerStatuses,
		corev1.ContainerStatus{Name: proxyContainer},
	)
	if PodReady(pod) {
		t.Error("sidecar not ready: want not ready")
	}
	pod = readyPodObj("p")
	pod.Status.ContainerStatuses = pod.Status.ContainerStatuses[:1]
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: proxyContainer, Ready: true}}
	if !PodReady(pod) {
		t.Error("native sidecar (init container): want ready")
	}
}

func TestReadyPodSkipsPodsThatAreNotReady(t *testing.T) {
	notReady := readyPodObj("a-not-ready")
	notReady.Status.Phase = corev1.PodPending
	cl := fakeClient(notReady, readyPodObj("b-ready"))
	got, err := ReadyPod(t.Context(), cl, "ns", "echo", labels)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "b-ready" {
		t.Errorf("pod = %s", got.Name)
	}
	if _, err := ReadyPod(t.Context(), cl, "ns", "curl", map[string]string{"app": "curl"}); err == nil {
		t.Error("no pods: want error")
	}
}

func TestListPodsLeavesOutShuttingDownPods(t *testing.T) {
	gone := readyPodObj("gone")
	now := metav1.Now()
	gone.DeletionTimestamp = &now
	gone.Finalizers = []string{"test/hold"} // the fake client keeps an object that has one
	cl := fakeClient(gone, readyPodObj("stays"))
	pods, err := ListPods(t.Context(), cl, "ns", labels)
	if err != nil {
		t.Fatal(err)
	}
	if len(pods) != 1 || pods[0].Name != "stays" {
		t.Fatalf("pods = %v, want only stays", pods)
	}
}

func TestWaitPodsReadyPasses(t *testing.T) {
	cl := fakeClient(readyPodObj("echo-1"))
	if err := WaitPodsReady(t.Context(), nil, cl, "ns", labels, 1, time.Minute, time.Millisecond); err != nil {
		t.Fatal(err)
	}
}

func TestWaitPodsReadyTimeoutSaysWhy(t *testing.T) {
	pod := readyPodObj("echo-1")
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: "echo",
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"},
			},
		}},
	}
	err := WaitPodsReady(
		context.Background(),
		nil,
		fakeClient(pod),
		"ns",
		labels,
		1,
		100*time.Millisecond,
		10*time.Millisecond,
	)
	if err == nil || !strings.Contains(err.Error(), "timeout: 0/1 ready (ImagePullBackOff)") {
		t.Fatalf("got %v", err)
	}
}

func TestReadinessCountsAndExplains(t *testing.T) {
	if n, status := Readiness(nil, 2); n != 0 || status != "0/2 ready (no pods)" {
		t.Errorf("no pods: n = %d, status = %q", n, status)
	}
	n, status := Readiness([]corev1.Pod{*readyPodObj("a")}, 1)
	if n != 1 || status != "1/1 ready" {
		t.Errorf("ready: n = %d, status = %q", n, status)
	}
}
