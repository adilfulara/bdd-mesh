// Package objects builds the Kubernetes and Istio objects the mesh API applies. It is pure:
// every builder takes plain values and returns a new object. It never imports pkg/mesh.
package objects

import (
	"maps"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const (
	// ScenarioLabel marks every namespace and created object with its scenario suffix.
	ScenarioLabel = "mesh.lab/scenario"
	// RunLabel marks created namespaces and objects with the optional run ID.
	RunLabel = "mesh.lab/run"

	injectionLabel  = "istio-injection"
	revisionLabel   = "istio.io/rev"
	servicePortName = "http"
)

// Namespace returns a namespace with sidecar injection on, marked with the scenario suffix.
// A non-empty revision picks that Istio control plane (istio.io/rev); an empty one uses
// istio-injection=enabled. When runID is non-empty, it also carries the mesh.lab/run label.
func Namespace(name, scenario, runID, revision string) *corev1.Namespace {
	labels := map[string]string{ScenarioLabel: scenario}
	if revision != "" {
		labels[revisionLabel] = revision
	} else {
		labels[injectionLabel] = "enabled"
	}
	if runID != "" {
		labels[RunLabel] = runID
	}
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   name,
		Labels: labels,
	}}
}

// ServiceAccount returns a service account.
func ServiceAccount(name, ns string) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
}

// DeploymentSpec is what Deployment needs to know about a workload.
type DeploymentSpec struct {
	Name, Namespace    string
	Labels             map[string]string
	Container, Image   string
	Command, Args      []string
	Env                []corev1.EnvVar
	TargetPort         int32 // zero means the container declares no port
	Replicas           int32
	ServiceAccountName string
}

// Deployment returns a Deployment with one app container.
func Deployment(s DeploymentSpec) *appsv1.Deployment {
	app := corev1.Container{
		Name:    s.Container,
		Image:   s.Image,
		Command: slices.Clone(s.Command),
		Args:    slices.Clone(s.Args),
		Env:     slices.Clone(s.Env),
	}
	if s.TargetPort > 0 {
		app.Ports = []corev1.ContainerPort{{ContainerPort: s.TargetPort}}
	}
	replicas := s.Replicas
	return &appsv1.Deployment{
		ObjectMeta: meta(s.Name, s.Namespace, s.Labels),
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: maps.Clone(s.Labels)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: maps.Clone(s.Labels)},
				Spec: corev1.PodSpec{
					ServiceAccountName: s.ServiceAccountName,
					Containers:         []corev1.Container{app},
				},
			},
		},
	}
}

// Service returns a Service that selects the labels, or nil when port is zero.
func Service(name, ns string, labels map[string]string, port, target int32) *corev1.Service {
	if port == 0 {
		return nil
	}
	return &corev1.Service{
		ObjectMeta: meta(name, ns, labels),
		Spec: corev1.ServiceSpec{
			Selector: maps.Clone(labels),
			Ports: []corev1.ServicePort{{
				Name:       servicePortName,
				Port:       port,
				TargetPort: intstr.FromInt32(target),
			}},
		},
	}
}

func meta(name, ns string, labels map[string]string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: ns, Labels: maps.Clone(labels)}
}

// MergeServiceAccount replaces the labels of existing.
func MergeServiceAccount(existing, desired *corev1.ServiceAccount) {
	existing.Labels = desired.Labels
}

// MergeDeployment replaces the labels and spec of existing.
func MergeDeployment(existing, desired *appsv1.Deployment) {
	existing.Labels = desired.Labels
	existing.Spec = desired.Spec
}

// MergeService keeps the cluster IP, which the API server assigns and does not allow to change.
func MergeService(existing, desired *corev1.Service) {
	existing.Labels = desired.Labels
	existing.Spec.Selector = desired.Spec.Selector
	existing.Spec.Ports = desired.Spec.Ports
}
