package steps

import (
	"strings"
	"testing"
	"time"
)

func TestWorkloadFrom(t *testing.T) {
	w, err := workloadFrom(map[string]string{
		"name": "echo", "role": "echo", "namespace": "ns-server",
		"cluster": "cluster-2", "replicas": "", "port": "9000:8080",
	}, Timeouts{Ready: 7 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if w.Name() != "echo" || w.Namespace() != "ns-server" || w.Cluster() != "cluster-2" {
		t.Errorf("got name %q, namespace %q, cluster %q", w.Name(), w.Namespace(), w.Cluster())
	}
	if got := w.ReadyTimeout(); got != 7*time.Second {
		t.Errorf("ready timeout = %s, want 7s from the config", got)
	}
	if w.ServicePort() != 9000 || w.TargetPort() != 8080 {
		t.Errorf("got ports %d:%d, want 9000:8080", w.ServicePort(), w.TargetPort())
	}
}

func TestWorkloadFromAnyImage(t *testing.T) {
	w, err := workloadFrom(map[string]string{
		"name": "api", "namespace": "ns-server",
		"image": "docker.io/mccutchen/go-httpbin:v2.15.0", "port": "80:8080",
	}, DefaultConfig().Timeouts)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Validate(); err != nil || w.ServicePort() != 80 {
		t.Errorf("got %v, service port %d", err, w.ServicePort())
	}
}

func TestWorkloadFromRejectsTypos(t *testing.T) {
	for name, row := range map[string]map[string]string{
		"unknown role":   {"name": "x", "role": "nginx", "namespace": "ns"},
		"unknown column": {"name": "x", "role": "curl", "namespace": "ns", "replica": "2"},
		"bad port":       {"name": "x", "role": "curl", "namespace": "ns", "port": "80"},
		"no image":       {"name": "x", "namespace": "ns"},
	} {
		_, err := workloadFrom(row, DefaultConfig().Timeouts)
		if err == nil || !strings.Contains(err.Error(), strings.Fields(name)[1]) {
			t.Errorf("%s: got error %v", name, err)
		}
	}
}
