package kube

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/rest"
)

func gatewaySvc(targetPort intstr.IntOrString) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "istio-ingress", Namespace: "istio-ingress"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"istio": "ingress"},
			Ports: []corev1.ServicePort{{
				Name:       "http2",
				Port:       80,
				TargetPort: targetPort,
			}},
		},
	}
}

func gatewayPod(name string, ready bool, ports ...corev1.ContainerPort) *corev1.Pod {
	phase := corev1.PodPending
	var conds []corev1.PodCondition
	if ready {
		phase = corev1.PodRunning
		conds = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "istio-ingress",
			Labels:    map[string]string{"istio": "ingress"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "istio-proxy", Ports: ports}},
		},
		Status: corev1.PodStatus{Phase: phase, Conditions: conds},
	}
}

func TestResolveServiceTargetNumericAndUnsetPort(t *testing.T) {
	tests := []struct {
		name       string
		targetPort intstr.IntOrString
		wantPort   int32
	}{
		{"numeric targetPort", intstr.FromInt32(8080), 8080},
		{"unset targetPort defaults to service port", intstr.IntOrString{}, 80},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cl := fakeClient(
				gatewaySvc(tc.targetPort),
				gatewayPod("a-not-ready", false),
				gatewayPod("b-ready", true),
			)
			got, err := ResolveServiceTarget(t.Context(), cl, "istio-ingress", "istio-ingress", 80)
			if err != nil {
				t.Fatalf("ResolveServiceTarget: %v", err)
			}
			want := PortForwardTarget{
				Namespace:  "istio-ingress",
				Pod:        "b-ready",
				TargetPort: tc.wantPort,
			}
			if got != want {
				t.Errorf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestResolveServiceTargetNamedPort(t *testing.T) {
	cl := fakeClient(
		gatewaySvc(intstr.FromString("http2")),
		gatewayPod("gw-1", true, corev1.ContainerPort{Name: "http2", ContainerPort: 8080}),
	)
	got, err := ResolveServiceTarget(t.Context(), cl, "istio-ingress", "istio-ingress", 80)
	if err != nil {
		t.Fatalf("ResolveServiceTarget: %v", err)
	}
	if got.Pod != "gw-1" || got.TargetPort != 8080 {
		t.Errorf("got %+v, want gw-1:8080", got)
	}

	missingPortPod := fakeClient(
		gatewaySvc(intstr.FromString("http2")),
		gatewayPod("gw-1", true, corev1.ContainerPort{Name: "other", ContainerPort: 9090}),
	)
	_, err = ResolveServiceTarget(t.Context(), missingPortPod, "istio-ingress", "istio-ingress", 80)
	if err == nil || !strings.Contains(err.Error(), `no TCP container port named "http2"`) {
		t.Errorf("got %v, want missing named port error", err)
	}
}

func TestResolveServiceTargetTCPOnlyAndSkipsDeletingPods(t *testing.T) {
	t.Run("ignores UDP service and container ports", func(t *testing.T) {
		svc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "istio-ingress", Namespace: "istio-ingress"},
			Spec: corev1.ServiceSpec{
				Selector: map[string]string{"istio": "ingress"},
				Ports: []corev1.ServicePort{
					{
						Name:       "udp-80",
						Port:       80,
						Protocol:   corev1.ProtocolUDP,
						TargetPort: intstr.FromInt32(9999),
					},
					{
						Name:       "tcp-80",
						Port:       80,
						Protocol:   corev1.ProtocolTCP,
						TargetPort: intstr.FromString("http2"),
					},
				},
			},
		}
		pod := gatewayPod(
			"gw-1",
			true,
			corev1.ContainerPort{Name: "http2", ContainerPort: 7777, Protocol: corev1.ProtocolUDP},
			corev1.ContainerPort{Name: "http2", ContainerPort: 8080, Protocol: corev1.ProtocolTCP},
		)
		got, err := ResolveServiceTarget(
			t.Context(), fakeClient(svc, pod), "istio-ingress", "istio-ingress", 80,
		)
		if err != nil {
			t.Fatalf("ResolveServiceTarget: %v", err)
		}
		if got.TargetPort != 8080 {
			t.Errorf("TargetPort = %d, want 8080 (TCP)", got.TargetPort)
		}

		udpOnlySvc := gatewaySvc(intstr.FromInt32(80))
		udpOnlySvc.Spec.Ports[0].Protocol = corev1.ProtocolUDP
		if _, err := ResolveServiceTarget(
			t.Context(), fakeClient(udpOnlySvc, pod), "istio-ingress", "istio-ingress", 80,
		); err == nil || !strings.Contains(err.Error(), "no TCP port 80") {
			t.Errorf("UDP-only service: got %v, want no TCP port error", err)
		}
	})

	t.Run("skips deleting pod", func(t *testing.T) {
		deleting := gatewayPod("a-deleting", true)
		now := metav1.Now()
		deleting.DeletionTimestamp = &now
		deleting.Finalizers = []string{"test/hold"}
		cl := fakeClient(gatewaySvc(intstr.FromInt32(80)), deleting, gatewayPod("b-ready", true))
		got, err := ResolveServiceTarget(t.Context(), cl, "istio-ingress", "istio-ingress", 80)
		if err != nil {
			t.Fatalf("ResolveServiceTarget: %v", err)
		}
		if got.Pod != "b-ready" {
			t.Errorf("Pod = %q, want b-ready", got.Pod)
		}
	})
}

func TestResolveServiceTargetErrors(t *testing.T) {
	t.Run("missing service", func(t *testing.T) {
		_, err := ResolveServiceTarget(
			t.Context(), fakeClient(), "istio-ingress", "istio-ingress", 80,
		)
		if err == nil || !strings.Contains(err.Error(), "get service") {
			t.Errorf("got %v, want get service error", err)
		}
	})
	t.Run("missing port", func(t *testing.T) {
		cl := fakeClient(gatewaySvc(intstr.FromInt32(80)), gatewayPod("gw-1", true))
		_, err := ResolveServiceTarget(t.Context(), cl, "istio-ingress", "istio-ingress", 443)
		if err == nil || !strings.Contains(err.Error(), "has no TCP port 443") {
			t.Errorf("got %v, want missing port error", err)
		}
	})
	t.Run("no ready pod", func(t *testing.T) {
		cl := fakeClient(gatewaySvc(intstr.FromInt32(80)), gatewayPod("gw-1", false))
		_, err := ResolveServiceTarget(t.Context(), cl, "istio-ingress", "istio-ingress", 80)
		if err == nil || !strings.Contains(err.Error(), "no ready pod") {
			t.Errorf("got %v, want no ready pod error", err)
		}
	})
}

func TestBoundedDialConfigAndCloseBound(t *testing.T) {
	orig := &rest.Config{Host: "https://127.0.0.1:6443"}
	got := boundedDialConfig(t.Context(), orig)
	if got.Timeout != maxDialTimeout || orig.Timeout != 0 {
		t.Errorf("bounded=%s orig=%s, want %s and 0", got.Timeout, orig.Timeout, maxDialTimeout)
	}

	shortCtx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	short := boundedDialConfig(shortCtx, orig)
	if short.Timeout <= 0 || short.Timeout > 200*time.Millisecond {
		t.Errorf("short timeout = %s, want within (0, 200ms]", short.Timeout)
	}

	// Close must return after closeWait even if ForwardPorts never closes done.
	pf := &PortForward{
		stopCh:    make(chan struct{}),
		done:      make(chan struct{}),
		closeWait: 20 * time.Millisecond,
	}
	start := time.Now()
	pf.Close()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Close took %s, want bounded wait", elapsed)
	}
}

func TestCappedBufferConcurrentAndBounded(t *testing.T) {
	buf := &cappedBuffer{max: maxErrOutBytes}
	chunk := []byte(strings.Repeat("x", 1024))
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			n, err := buf.Write(chunk)
			if err != nil || n != len(chunk) {
				t.Errorf("Write = (%d, %v), want (%d, nil)", n, err, len(chunk))
			}
		})
	}
	wg.Wait()
	if got := len(buf.String()); got != maxErrOutBytes {
		t.Errorf("len = %d, want %d", got, maxErrOutBytes)
	}
}

func TestWaitPortForwardReadyPrefersCtxErrWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	done := make(chan struct{})
	close(done)
	pf := &PortForward{stopCh: make(chan struct{}), done: done}
	errCh := make(chan error, 1)
	errCh <- nil // ForwardPorts returned nil after stopCh closed

	err := waitPortForwardReady(
		ctx,
		PortForwardTarget{Namespace: "istio-ingress", Pod: "gw-1"},
		make(chan struct{}),
		errCh,
		&cappedBuffer{max: maxErrOutBytes},
		pf,
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if strings.Contains(err.Error(), "stopped before ready") {
		t.Errorf("error %q should not say stopped before ready", err)
	}
}
