// Package mesh is the test API for a zero-trust Istio mesh. It holds the mesh domain:
// clusters, workloads, requests and the actions that deploy and call them. The background work,
// checks and cleanups of one scenario live in internal/scenario, and mesh builds on it.
package mesh

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

// Scenario holds the mesh state of one scenario: its clusters, run ID, variables, the revision
// of each namespace it uses, and its deployed workloads. It embeds *scenario.Scenario, which
// holds the suffix, logger, background work, checks and cleanups.
type Scenario struct {
	*scenario.Scenario
	clusters *Clusters
	runID    string
	gateway  GatewayConfig
	vars     map[string]string // Options.Vars plus suffix
	varsErr  error             // ValidateVars(Options.Vars); returned by every use of vars

	mu        sync.Mutex // guards workloads and revisions; never held while work runs
	workloads map[string]Workload
	revisions map[namespaceKey]string
}

// namespaceKey names a logical namespace on one cluster.
type namespaceKey struct{ cluster, ns string }

// Options configures a mesh scenario.
type Options struct {
	Scenario scenario.Options  // timeouts, cleanup limits and the logger
	RunID    string            // optional; labels what the scenario creates (mesh.lab/run)
	Gateway  GatewayConfig     // where gateway checks connect
	Vars     map[string]string // environment values for Expand and jq; must pass ValidateVars
}

// NewScenario creates a mesh scenario backed by a new scenario.Scenario. When opts.RunID is set,
// the namespaces, objects and gateway objects that the scenario creates carry the mesh.lab/run
// label. The zero opts.Gateway port-forwards to istio-ingress/istio-ingress, port 80.
// A bad name in opts.Vars fails the first Expand, ValidateObject or CheckObject.
func NewScenario(parent context.Context, cs *Clusters, opts Options) *Scenario {
	s := &Scenario{
		Scenario:  scenario.NewScenario(parent, opts.Scenario),
		clusters:  cs,
		runID:     opts.RunID,
		gateway:   opts.Gateway,
		varsErr:   ValidateVars(opts.Vars),
		workloads: map[string]Workload{},
		revisions: map[namespaceKey]string{},
	}
	s.vars = maps.Clone(opts.Vars)
	if s.vars == nil {
		s.vars = map[string]string{}
	}
	s.vars[suffixVar] = s.Suffix()
	return s
}

type scenarioKey struct{}

// WithScenario returns a context that carries sc.
func WithScenario(ctx context.Context, sc *Scenario) context.Context {
	return context.WithValue(ctx, scenarioKey{}, sc)
}

// ScenarioFrom returns the scenario in ctx, or nil when there is none.
func ScenarioFrom(ctx context.Context) *Scenario {
	sc, _ := ctx.Value(scenarioKey{}).(*Scenario)
	return sc
}

// RunID returns the run identifier carried on namespaces as mesh.lab/run, or "" when unset.
func (s *Scenario) RunID() string { return s.runID }

// Namespace returns the real name of a logical namespace in this scenario,
// for example "ns-server" becomes "ns-server-a1b2c3d4".
func (s *Scenario) Namespace(logical string) string { return logical + "-" + s.Suffix() }

// Expand replaces $name and ${name} in text with the scenario's variables, including the
// built-in $suffix, and ${namespace:<name>} with the real name of a logical namespace. $$ is a
// literal $. An unknown name, ${} or an unclosed ${ is an error.
func (s *Scenario) Expand(text string) (string, error) {
	if s.varsErr != nil {
		return "", s.varsErr
	}
	return expandVars(text, s.vars)
}

// claimRevision fixes the revision of a namespace on its first use. A later use passes when
// it is empty or the same. "" is a value: the namespace has no revision.
func (s *Scenario) claimRevision(cluster, ns, revision string) error {
	if err := s.checkLogical(ns); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return claim(s.revisions, cluster, ns, revision)
}

// checkRevisions applies the claim rule for ws to a copy of the claims, so a batch can be
// checked before any of it starts.
func (s *Scenario) checkRevisions(ws []Workload) error {
	s.mu.Lock()
	revisions := maps.Clone(s.revisions)
	s.mu.Unlock()
	for _, w := range ws {
		err := s.checkLogical(w.ns)
		if err == nil {
			err = claim(revisions, w.cluster, w.ns, w.revision)
		}
		if err != nil {
			return fmt.Errorf("mesh: workload %q: %w", w.name, err)
		}
	}
	return nil
}

// checkLogical rejects a real namespace name where a logical one belongs. Without it,
// ${namespace:x} in a namespace column would get the suffix twice and fail only at a timeout.
func (s *Scenario) checkLogical(ns string) error {
	if logical, ok := strings.CutSuffix(ns, "-"+s.Suffix()); ok {
		return fmt.Errorf("namespace %q is a real name; write %q", ns, logical)
	}
	return nil
}

// claim records revision for a namespace in revisions, or reports why it conflicts.
func claim(revisions map[namespaceKey]string, cluster, ns, revision string) error {
	key := namespaceKey{cluster, ns}
	have, ok := revisions[key]
	switch {
	case !ok:
		revisions[key] = revision
	case revision == "" || revision == have:
	case have == "":
		return fmt.Errorf(
			"namespace %q (%s) was first used without a revision; "+
				"set revision %q on the first step that uses it",
			ns, cluster, revision,
		)
	default:
		return fmt.Errorf("namespace %q (%s) already uses revision %q; got %q",
			ns, cluster, have, revision)
	}
	return nil
}

// revisionOf returns the claimed revision of a namespace, and claims "no revision" for a
// namespace that no step claimed.
func (s *Scenario) revisionOf(cluster, ns string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := namespaceKey{cluster, ns}
	if _, ok := s.revisions[key]; !ok {
		s.revisions[key] = ""
	}
	return s.revisions[key]
}

// Clusters returns the cluster registry the scenario runs on.
func (s *Scenario) Clusters() *Clusters { return s.clusters }

// GatewayConfig returns the gateway settings for this scenario.
func (s *Scenario) GatewayConfig() GatewayConfig { return s.gateway }

// Workload returns the resolved spec of a workload started by Deploy. Its cluster is set.
func (s *Scenario) Workload(name string) (Workload, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.workloads[name]
	if !ok {
		return Workload{}, fmt.Errorf(
			"workload %q is not in this scenario: %w",
			name,
			scenario.ErrNotFound,
		)
	}
	return w, nil
}

func (s *Scenario) rememberWorkload(w Workload) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workloads[w.name] = w
}

// clusterOf returns the workload's cluster, or the default cluster when it has none.
func (s *Scenario) clusterOf(w Workload) (string, error) {
	if w.cluster != "" {
		return w.cluster, nil
	}
	if s.clusters == nil {
		return "", errors.New("mesh: scenario has no clusters")
	}
	return s.clusters.Default(), nil
}

// clientFor returns the shared client of a cluster.
func (s *Scenario) clientFor(cluster string) (client.Client, error) {
	if s.clusters == nil {
		return nil, errors.New("scenario has no clusters")
	}
	return s.clusters.Get(cluster)
}

// execIn runs cmd in the workload's app container, in a Ready pod.
func (s *Scenario) execIn(
	ctx context.Context,
	w Workload,
	cmd []string,
) (kube.ExecResult, error) {
	t, err := w.resolve(s)
	if err != nil {
		return kube.ExecResult{}, err
	}
	exec, err := s.clusters.executor(t.cluster)
	if err != nil {
		return kube.ExecResult{}, err
	}
	pod, err := kube.ReadyPod(ctx, t.client, t.ns, w.name, w.labels)
	if err != nil {
		return kube.ExecResult{}, err
	}
	return exec.Exec(ctx, pod.Namespace, pod.Name, w.Container(), cmd)
}
