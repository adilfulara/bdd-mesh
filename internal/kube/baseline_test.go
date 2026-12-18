package kube

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func meshConfigMapObj(meshYAML string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: istioNamespace, Name: meshConfigMap},
		Data:       map[string]string{"mesh": meshYAML},
	}
}

func TestTrustDomain(t *testing.T) {
	tests := []struct {
		name, mesh, want string
	}{
		{"default when unset", "outboundTrafficPolicy:\n  mode: REGISTRY_ONLY\n", "cluster.local"},
		{"read from mesh config", "trustDomain: lab.example\n", "lab.example"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := TrustDomain(t.Context(), fakeClient(meshConfigMapObj(tt.mesh)))
			if err != nil {
				t.Fatalf("TrustDomain: %v", err)
			}
			if got != tt.want {
				t.Errorf("trust domain = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestTrustDomainNeedsMeshConfig(t *testing.T) {
	if _, err := TrustDomain(t.Context(), fakeClient()); err == nil {
		t.Fatal("want error when the mesh configmap is missing")
	}
}
