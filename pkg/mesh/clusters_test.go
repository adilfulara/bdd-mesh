package mesh

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func writeClustersFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "clusters.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadClustersValidation(t *testing.T) {
	tests := []struct {
		name, body, want string
	}{
		{"no clusters", "default: a\nclusters: []\n", "no clusters"},
		{
			"duplicate names",
			"default: a\nclusters:\n- {name: a, context: x}\n- {name: a, context: y}\n",
			`duplicate cluster name "a"`,
		},
		{
			"default not listed",
			"default: z\nclusters:\n- {name: a, context: x}\n",
			`default cluster "z" is not listed`,
		},
		{"empty name", "default: a\nclusters:\n- {context: x}\n", "has no name"},
		{"unknown field", "default: a\nbogus: 1\nclusters:\n- {name: a, context: x}\n", "bogus"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := LoadClusters(writeClustersFile(t, tt.body))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestLoadClustersMissingFile(t *testing.T) {
	if _, err := LoadClusters(filepath.Join(t.TempDir(), "nope.yaml")); err == nil {
		t.Fatal("want error for a missing file")
	}
}

func TestLoadClustersUnknownContext(t *testing.T) {
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "empty-kubeconfig"))
	_, err := LoadClusters(
		writeClustersFile(t, "default: a\nclusters:\n- {name: a, context: missing}\n"),
	)
	if err == nil || !strings.Contains(err.Error(), `cluster "a"`) {
		t.Fatalf("error = %v, want it to name cluster a", err)
	}
}

func TestClustersLookups(t *testing.T) {
	cs := testClusters(t)
	if got := cs.Default(); got != "cluster-1" {
		t.Errorf("Default = %q", got)
	}
	if _, err := cs.Get("cluster-1"); err != nil {
		t.Errorf("Get known: %v", err)
	}
	if _, err := cs.Get("nope"); err == nil {
		t.Error("Get unknown: want error")
	}
	if _, err := cs.executor("nope"); err == nil {
		t.Error("executor unknown: want error")
	}
}

// testClusters builds a registry of one cluster on a fake client.
func testClusters(t *testing.T, objs ...client.Object) *Clusters {
	t.Helper()
	s, err := newScheme()
	if err != nil {
		t.Fatalf("newScheme: %v", err)
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
	cs, err := NewClusters("cluster-1", map[string]client.Client{"cluster-1": cl})
	if err != nil {
		t.Fatalf("NewClusters: %v", err)
	}
	return cs
}

func TestNewClusters(t *testing.T) {
	cs := testClusters(t)
	if got := cs.Names(); len(got) != 1 || got[0] != "cluster-1" {
		t.Errorf("Names = %v", got)
	}
	if _, err := cs.executor("cluster-1"); err == nil {
		t.Error("executor on a fake cluster: want error, exec is not available")
	}
	if _, err := NewClusters("z", map[string]client.Client{"a": nil}); err == nil {
		t.Error("want error when the default cluster is not listed")
	}
}

// minimalKubeconfig has one context, "lab", for a server that is never called.
const minimalKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: lab
  cluster: {server: "https://127.0.0.1:1"}
users:
- name: lab
  user: {token: x}
contexts:
- name: lab
  context: {cluster: lab, user: lab}
`

func TestLoadClustersKubeconfigIsRelativeToClustersFile(t *testing.T) {
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "empty-kubeconfig"))
	p := writeClustersFile(
		t,
		"default: a\nclusters:\n- {name: a, context: lab, kubeconfig: kc.yaml}\n",
	)
	if err := os.WriteFile(filepath.Join(filepath.Dir(p), "kc.yaml"), []byte(minimalKubeconfig), 0o600); err != nil {
		t.Fatal(err)
	}
	cs, err := LoadClusters(p)
	if err != nil {
		t.Fatalf("LoadClusters: %v", err)
	}
	if got := cs.Context("a"); got != "lab" {
		t.Errorf("Context(a) = %q, want lab", got)
	}
	if _, err := cs.mapper("a"); err != nil {
		t.Errorf("mapper(a): %v", err)
	}
}

func TestLoadClustersMissingKubeconfig(t *testing.T) {
	p := writeClustersFile(
		t,
		"default: a\nclusters:\n- {name: a, context: lab, kubeconfig: nope.yaml}\n",
	)
	_, err := LoadClusters(p)
	if err == nil || !strings.Contains(err.Error(), "nope.yaml") {
		t.Fatalf("error = %v, want it to name nope.yaml", err)
	}
}

func TestResolvePath(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct{ in, want string }{
		{"", ""},
		{"/abs/kc", "/abs/kc"},
		{"~/kc", filepath.Join(home, "kc")},
		{"kc", filepath.Join("/dir", "kc")},
	}
	for _, tt := range tests {
		got, err := resolvePath(tt.in, "/dir")
		if err != nil || got != tt.want {
			t.Errorf("resolvePath(%q) = %q, %v; want %q", tt.in, got, err, tt.want)
		}
	}
}

func TestClustersMapperAndContext(t *testing.T) {
	cs := testClusters(t)
	if got := cs.Context("cluster-1"); got != "" {
		t.Errorf("Context on fake cluster = %q, want empty", got)
	}
	if got := cs.Context("nope"); got != "" {
		t.Errorf("Context on unknown cluster = %q, want empty", got)
	}
	if _, err := cs.mapper("cluster-1"); err == nil {
		t.Error("mapper on cluster without mapper: want error")
	}

	s, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	m := meta.NewDefaultRESTMapper(nil)
	withMapper, err := NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		WithRESTMapper("cluster-1", m),
	)
	if err != nil {
		t.Fatalf("NewClusters with mapper: %v", err)
	}
	got, err := withMapper.mapper("cluster-1")
	if err != nil || got != m {
		t.Fatalf("mapper = %v, %v; want %v", got, err, m)
	}
	if _, err := NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		WithRESTMapper("nope", m),
	); err == nil {
		t.Error("WithRESTMapper for unknown cluster: want error")
	}
}

func TestClustersLabAndDiscovery(t *testing.T) {
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "empty-kubeconfig"))
	p := writeClustersFile(t, `default: a
clusters:
  - name: a
    context: lab
    kubeconfig: kc.yaml
    lab: true
  - name: b
    context: lab
    kubeconfig: kc.yaml
`)
	kcPath := filepath.Join(filepath.Dir(p), "kc.yaml")
	if err := os.WriteFile(kcPath, []byte(minimalKubeconfig), 0o600); err != nil {
		t.Fatal(err)
	}
	cs, err := LoadClusters(p)
	if err != nil {
		t.Fatalf("LoadClusters: %v", err)
	}
	if !cs.IsLab("a") {
		t.Error("IsLab(a) = false, want true")
	}
	if cs.IsLab("b") {
		t.Error("IsLab(b) = true, want false when lab is omitted")
	}
	if cs.IsLab("") || cs.IsLab("unknown") {
		t.Error("IsLab on empty or unknown name = true, want false")
	}
	var nilCS *Clusters
	if nilCS.IsLab("a") {
		t.Error("nil Clusters.IsLab = true, want false")
	}
	if _, err := cs.Discovery("a"); err != nil {
		t.Errorf("Discovery(a): %v", err)
	}

	fakeCS := testClusters(t)
	if fakeCS.IsLab("cluster-1") {
		t.Error("NewClusters default IsLab = true, want false")
	}
	if _, err := fakeCS.Discovery("cluster-1"); err == nil {
		t.Error("Discovery on fake cluster without WithDiscovery: want error")
	}
	s, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	labCS, err := NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		WithLab("cluster-1"),
	)
	if err != nil {
		t.Fatalf("NewClusters WithLab: %v", err)
	}
	if !labCS.IsLab("cluster-1") {
		t.Error("IsLab after WithLab = false, want true")
	}
	if _, err := NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		WithLab("nope"),
	); err == nil {
		t.Error("WithLab unknown cluster: want error")
	}
}
