// Package kube holds the Kubernetes operations behind the mesh API. It takes plain values
// and a client, and never imports pkg/mesh.
package kube

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const proxyContainer = "istio-proxy"

// ListPods lists the pods in ns with the labels, leaving out pods that are shutting down.
func ListPods(
	ctx context.Context,
	c client.Client,
	ns string,
	labels map[string]string,
) ([]corev1.Pod, error) {
	var list corev1.PodList
	if err := c.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels(labels)); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(
		list.Items,
		func(p corev1.Pod) bool { return p.DeletionTimestamp != nil },
	), nil
}

// ReadyPod returns a Ready pod of the workload. Pods are sorted by name, so the pick is stable.
func ReadyPod(
	ctx context.Context,
	c client.Client,
	ns, workload string,
	labels map[string]string,
) (corev1.Pod, error) {
	pods, err := ListPods(ctx, c, ns, labels)
	if err != nil {
		return corev1.Pod{}, fmt.Errorf("list pods of %s: %w", workload, err)
	}
	slices.SortFunc(pods, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	for _, p := range pods {
		if PodReady(&p) {
			return p, nil
		}
	}
	return corev1.Pod{}, fmt.Errorf("no ready pod for workload %s", workload)
}

// WaitPodsReady polls until want pods are ready or ctx ends. It gives up after within.
func WaitPodsReady(
	ctx context.Context,
	log *slog.Logger,
	c client.Client,
	ns string,
	labels map[string]string,
	want int32,
	within, every time.Duration,
) error {
	log = orDiscard(log)
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	tick := time.NewTicker(every)
	defer tick.Stop()
	last := "no check yet"
	for try := 1; ; try++ {
		pods, err := ListPods(ctx, c, ns, labels)
		if err != nil {
			last = fmt.Sprintf("list pods: %v", err)
		} else if n, status := Readiness(pods, want); n >= int(want) {
			log.DebugContext(ctx, "ready wait", "try", try, "status", "passed", "namespace", ns, "got", status)
			return nil
		} else {
			last = status
		}
		log.DebugContext(ctx, "ready wait",
			"try", try, "status", "waiting", "namespace", ns, "got", last, "wait", every)
		select {
		case <-ctx.Done():
			what := "canceled"
			if ctx.Err() == context.DeadlineExceeded {
				what = "timeout"
			}
			return fmt.Errorf("%s: %s: %w", what, last, ctx.Err())
		case <-tick.C:
		}
	}
}

// Readiness counts the ready pods and describes the state, for example
// "0/1 ready (ImagePullBackOff)".
func Readiness(pods []corev1.Pod, want int32) (int, string) {
	ready := 0
	reasons := map[string]bool{}
	for i := range pods {
		if PodReady(&pods[i]) {
			ready++
			continue
		}
		reasons[podProblem(&pods[i])] = true
	}
	if len(pods) == 0 {
		reasons["no pods"] = true
	}
	status := fmt.Sprintf("%d/%d ready", ready, want)
	if ready >= int(want) || len(reasons) == 0 {
		return ready, status
	}
	var list []string
	for r := range reasons {
		list = append(list, r)
	}
	slices.Sort(list)
	return ready, fmt.Sprintf("%s (%s)", status, strings.Join(list, ", "))
}

// PodReady reports whether the pod is Ready and its istio-proxy container is ready.
func PodReady(p *corev1.Pod) bool {
	proxy, ok := proxyStatus(p)
	return p.Status.Phase == corev1.PodRunning && podHasReadyCondition(p) && ok && proxy.Ready
}

func podHasReadyCondition(p *corev1.Pod) bool {
	return slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

// proxyStatus finds the sidecar. It is an init container when Istio uses native sidecars.
func proxyStatus(p *corev1.Pod) (corev1.ContainerStatus, bool) {
	all := slices.Concat(p.Status.ContainerStatuses, p.Status.InitContainerStatuses)
	i := slices.IndexFunc(
		all,
		func(s corev1.ContainerStatus) bool { return s.Name == proxyContainer },
	)
	if i < 0 {
		return corev1.ContainerStatus{}, false
	}
	return all[i], true
}

// podProblem gives the most useful short reason why a pod is not ready.
func podProblem(p *corev1.Pod) string {
	for _, s := range slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses) {
		if w := s.State.Waiting; w != nil && w.Reason != "" {
			return w.Reason
		}
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason != "" {
			return c.Reason
		}
	}
	if _, ok := proxyStatus(p); !ok {
		return "no istio-proxy container"
	}
	return "not ready"
}
