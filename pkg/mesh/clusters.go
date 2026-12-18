package mesh

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	networkingv1 "istio.io/client-go/pkg/apis/networking/v1"
	securityv1 "istio.io/client-go/pkg/apis/security/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/adilfulara/bdd-mesh/internal/kube"
)

// Client-side rate limits. A hand-built rest.Config defaults to 5 and 10,
// which is too low for parallel scenarios.
const (
	clientQPS   = 50
	clientBurst = 100
)

// Clusters is the cluster registry. It is built once and shared by all
// scenarios. Each cluster has one client and one exec client.
type Clusters struct {
	def   string
	order []string // names in file order, for stable messages
	byKey map[string]*cluster
}

// podExecer runs a command in a container of a pod. *kube.Executor implements it.
type podExecer interface {
	Exec(ctx context.Context, ns, pod, container string, cmd []string) (kube.ExecResult, error)
}

// resettableMapper pairs a RESTMapper (such as restmapper.NewShortcutExpander) with its
// underlying resettable mapper (such as *restmapper.DeferredDiscoveryRESTMapper) so Reset always
// invalidates the discovery cache.
type resettableMapper struct {
	meta.RESTMapper
	meta.RESTMapperWithContext
	resetter meta.ResettableRESTMapper
}

func newResettableMapper(
	mapper meta.RESTMapper,
	resetter meta.ResettableRESTMapper,
) meta.RESTMapper {
	if mapper == nil || resetter == nil {
		return mapper
	}
	return &resettableMapper{
		RESTMapper:            mapper,
		RESTMapperWithContext: meta.ToRESTMapperWithContext(mapper),
		resetter:              resetter,
	}
}

func (m *resettableMapper) Reset() {
	if m.resetter != nil {
		m.resetter.Reset()
	}
}

func (m *resettableMapper) ResetWithContext(ctx context.Context) {
	if m.resetter == nil {
		return
	}
	if r, ok := m.resetter.(meta.ResettableRESTMapperWithContext); ok {
		r.ResetWithContext(ctx)
		return
	}
	m.resetter.Reset()
}

// cluster holds what the suite knows about one cluster.
type cluster struct {
	name    string
	context string // kubeconfig context from clusters.yaml, empty on NewClusters
	lab     bool   // true when clusters.yaml sets lab: true or WithLab was used
	client  client.Client
	exec    podExecer                    // nil on clusters from NewClusters
	restCfg *rest.Config                 // nil on clusters from NewClusters
	mapper  meta.RESTMapper              // nil on NewClusters unless set with WithRESTMapper
	disc    discovery.DiscoveryInterface // nil on NewClusters unless set with WithDiscovery
}

// ClusterOption configures a Clusters registry built with NewClusters.
type ClusterOption func(*Clusters) error

// WithRESTMapper sets the REST mapper for a cluster built with NewClusters.
func WithRESTMapper(clusterName string, mapper meta.RESTMapper) ClusterOption {
	return func(cs *Clusters) error {
		c, err := cs.lookup(clusterName)
		if err != nil {
			return err
		}
		c.mapper = mapper
		return nil
	}
}

// WithLab marks a cluster built with NewClusters as a lab cluster.
func WithLab(clusterName string) ClusterOption {
	return func(cs *Clusters) error {
		c, err := cs.lookup(clusterName)
		if err != nil {
			return err
		}
		c.lab = true
		return nil
	}
}

// WithDiscovery sets the discovery client for a cluster built with NewClusters.
func WithDiscovery(clusterName string, disc discovery.DiscoveryInterface) ClusterOption {
	return func(cs *Clusters) error {
		c, err := cs.lookup(clusterName)
		if err != nil {
			return err
		}
		c.disc = disc
		return nil
	}
}

// clustersFile is the shape of clusters.yaml.
type clustersFile struct {
	Default  string        `json:"default"`
	Clusters []clusterSpec `json:"clusters"`
}

type clusterSpec struct {
	Name    string `json:"name"`
	Context string `json:"context"`
	// Kubeconfig is optional. A relative path is relative to the clusters file, and a
	// leading ~/ is the home folder. Empty means $KUBECONFIG, then ~/.kube/config.
	Kubeconfig string `json:"kubeconfig,omitempty"`
	// Lab marks clusters where the control-plane stand-in is allowed to write mesh policy.
	Lab bool `json:"lab,omitempty"`
}

// newScheme builds the one scheme for every client: client-go types plus the
// Istio networking and security types.
func newScheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme,
		networkingv1.AddToScheme,
		securityv1.AddToScheme,
	} {
		if err := add(s); err != nil {
			return nil, fmt.Errorf("build scheme: %w", err)
		}
	}
	return s, nil
}

// LoadClusters reads clusters.yaml and builds one client per cluster.
// Kubeconfig comes from the default loading rules (KUBECONFIG, then ~/.kube/config).
func LoadClusters(path string) (*Clusters, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read clusters file: %w", err)
	}
	var f clustersFile
	if err := yaml.UnmarshalStrict(data, &f); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := f.validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	scheme, err := newScheme()
	if err != nil {
		return nil, err
	}
	cs := &Clusters{def: f.Default, byKey: map[string]*cluster{}}
	for _, spec := range f.Clusters {
		spec.Kubeconfig, err = resolvePath(spec.Kubeconfig, filepath.Dir(path))
		if err != nil {
			return nil, fmt.Errorf("cluster %q: %w", spec.Name, err)
		}
		c, err := buildCluster(spec, scheme)
		if err != nil {
			return nil, err
		}
		cs.add(c)
	}
	return cs, nil
}

// NewClusters builds a registry from ready clients, for tests that use fake clusters.
// These clusters have no exec client and no REST mapper unless opts set one.
func NewClusters(
	def string,
	clients map[string]client.Client,
	opts ...ClusterOption,
) (*Clusters, error) {
	if _, ok := clients[def]; !ok {
		return nil, fmt.Errorf("default cluster %q is not listed", def)
	}
	cs := &Clusters{def: def, byKey: map[string]*cluster{}}
	for _, name := range slices.Sorted(maps.Keys(clients)) {
		if name == "" {
			return nil, errors.New("cluster has no name")
		}
		cs.add(&cluster{name: name, client: clients[name]})
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(cs); err != nil {
			return nil, err
		}
	}
	return cs, nil
}

func (f clustersFile) validate() error {
	if len(f.Clusters) == 0 {
		return fmt.Errorf("no clusters listed")
	}
	seen := map[string]bool{}
	for i, c := range f.Clusters {
		if c.Name == "" {
			return fmt.Errorf("cluster %d has no name", i)
		}
		if seen[c.Name] {
			return fmt.Errorf("duplicate cluster name %q", c.Name)
		}
		seen[c.Name] = true
	}
	if !seen[f.Default] {
		return fmt.Errorf("default cluster %q is not listed", f.Default)
	}
	return nil
}

func buildCluster(spec clusterSpec, scheme *runtime.Scheme) (*cluster, error) {
	cfg, err := restConfig(spec.Context, spec.Kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("cluster %q: %w", spec.Name, err)
	}
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("cluster %q: create client: %w", spec.Name, err)
	}
	exec, err := kube.NewExecutor(cfg)
	if err != nil {
		return nil, fmt.Errorf("cluster %q: %w", spec.Name, err)
	}
	disc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("cluster %q: discovery client: %w", spec.Name, err)
	}
	cached := memory.NewMemCacheClient(disc)
	deferred := restmapper.NewDeferredDiscoveryRESTMapper(cached)
	mapper := newResettableMapper(
		restmapper.NewShortcutExpander(deferred, cached, nil),
		deferred,
	)
	return &cluster{
		name:    spec.Name,
		context: spec.Context,
		lab:     spec.Lab,
		client:  cl,
		exec:    exec,
		restCfg: cfg,
		mapper:  mapper,
		disc:    disc,
	}, nil
}

// resolvePath makes a kubeconfig path absolute: ~/ is the home folder, and a relative
// path is relative to dir. An empty path stays empty.
func resolvePath(p, dir string) (string, error) {
	switch {
	case p == "" || filepath.IsAbs(p):
		return p, nil
	case strings.HasPrefix(p, "~/"):
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("kubeconfig %q: %w", p, err)
		}
		return filepath.Join(home, p[2:]), nil
	default:
		return filepath.Join(dir, p), nil
	}
}

// restConfig loads one context. An empty kubeconfig uses the default loading rules.
func restConfig(kubeContext, kubeconfig string) (*rest.Config, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfig
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		rules,
		&clientcmd.ConfigOverrides{CurrentContext: kubeContext},
	).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig context %q: %w", kubeContext, err)
	}
	cfg.QPS = clientQPS
	cfg.Burst = clientBurst
	return cfg, nil
}

func (cs *Clusters) add(c *cluster) {
	if cs.byKey == nil {
		cs.byKey = map[string]*cluster{}
	}
	cs.order = append(cs.order, c.name)
	cs.byKey[c.name] = c
}

func (cs *Clusters) lookup(name string) (*cluster, error) {
	c, ok := cs.byKey[name]
	if !ok {
		return nil, fmt.Errorf("unknown cluster %q", name)
	}
	return c, nil
}

// Get returns the shared client for a cluster.
func (cs *Clusters) Get(name string) (client.Client, error) {
	c, err := cs.lookup(name)
	if err != nil {
		return nil, err
	}
	return c.client, nil
}

// Default returns the name of the default cluster.
func (cs *Clusters) Default() string { return cs.def }

// Context returns the kubeconfig context of a cluster from clusters.yaml, or "" when unset.
func (cs *Clusters) Context(name string) string {
	if cs == nil {
		return ""
	}
	c, ok := cs.byKey[name]
	if !ok {
		return ""
	}
	return c.context
}

// executor returns the exec client of a cluster.
func (cs *Clusters) executor(name string) (podExecer, error) {
	c, err := cs.lookup(name)
	if err != nil {
		return nil, err
	}
	if c.exec == nil {
		return nil, fmt.Errorf("cluster %q has no exec client, so exec is not available", name)
	}
	return c.exec, nil
}

// restConfig returns the REST config of a cluster, for port-forwarding.
func (cs *Clusters) restConfig(name string) (*rest.Config, error) {
	c, err := cs.lookup(name)
	if err != nil {
		return nil, err
	}
	if c.restCfg == nil {
		return nil, fmt.Errorf(
			"cluster %q has no REST config, so port-forward is not available",
			name,
		)
	}
	return c.restCfg, nil
}

// mapper returns the REST mapper of a cluster.
func (cs *Clusters) mapper(name string) (meta.RESTMapper, error) {
	c, err := cs.lookup(name)
	if err != nil {
		return nil, err
	}
	if c.mapper == nil {
		return nil, fmt.Errorf("cluster %q has no REST mapper", name)
	}
	return c.mapper, nil
}

// IsLab reports whether the named cluster is marked as a lab cluster. It returns false when
// the registry is nil, the name is empty or unknown, or lab is unset.
func (cs *Clusters) IsLab(name string) bool {
	if cs == nil || name == "" {
		return false
	}
	c, ok := cs.byKey[name]
	if !ok {
		return false
	}
	return c.lab
}

// Discovery returns the discovery client of a cluster.
func (cs *Clusters) Discovery(name string) (discovery.DiscoveryInterface, error) {
	if cs == nil {
		return nil, errors.New("mesh: cluster registry is nil")
	}
	c, err := cs.lookup(name)
	if err != nil {
		return nil, err
	}
	if c.disc == nil {
		return nil, fmt.Errorf("cluster %q has no discovery client", name)
	}
	return c.disc, nil
}

// Names returns the cluster names in file order.
func (cs *Clusters) Names() []string { return slices.Clone(cs.order) }
