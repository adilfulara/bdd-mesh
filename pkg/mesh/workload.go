package mesh

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/objects"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

// Images pinned in versions.env.
const (
	echoImage = "docker.io/mccutchen/go-httpbin:v2.15.0"
	curlImage = "docker.io/curlimages/curl:8.16.0"
)

const (
	// DefaultReadyWithin is how long Deploy waits for pods to become Ready.
	DefaultReadyWithin = 2 * time.Minute
	readyEvery         = time.Second

	// maxNamespaceLen leaves room for the "-<8-char suffix>" that Scenario.Namespace adds.
	maxNamespaceLen = validation.DNS1123LabelMaxLength - 1 - 8
)

// Workload is a Deployment, its ServiceAccount and an optional Service.
type Workload struct {
	name           string
	ns             string // logical namespace, without the scenario suffix
	cluster        string // empty means the default cluster
	image          string
	command        []string // replaces the image entrypoint; empty keeps it
	args           []string // replaces the image CMD; empty keeps it
	env            []corev1.EnvVar
	servicePort    int32 // zero means no Service
	targetPort     int32
	serviceAccount string
	revision       string // istio.io/rev of the namespace; empty means no opinion
	labels         map[string]string
	replicas       int32
	ready          time.Duration // zero means DefaultReadyWithin
}

// NewWorkload runs any image as one pod. The Deployment, its container and its service account
// take the name. It has no Service until Port. To call other workloads with Check, the image
// must have curl.
func NewWorkload(name, image string) Workload {
	return Workload{
		name:           name,
		image:          image,
		serviceAccount: name,
		labels:         map[string]string{"app": name},
		replicas:       1,
	}
}

// EchoServer is the preset for the go-httpbin server. It serves on 8080 behind a Service on 8000.
func EchoServer(name string) Workload {
	return NewWorkload(name, echoImage).Port(8000, 8080)
}

// CurlClient is the preset for a client that sleeps and runs curl through exec.
func CurlClient(name string) Workload {
	return NewWorkload(name, curlImage).Command("/bin/sleep", "infinity")
}

// clone copies the slice and map fields, so copies never share memory.
func (w Workload) clone() Workload {
	w.command = slices.Clone(w.command)
	w.args = slices.Clone(w.args)
	w.env = slices.Clone(w.env)
	w.labels = maps.Clone(w.labels)
	return w
}

// In sets the logical namespace. The scenario adds a unique suffix at run time.
func (w Workload) In(ns string) Workload {
	w = w.clone()
	w.ns = ns
	return w
}

// On sets the cluster. Without it the workload runs on the default cluster.
func (w Workload) On(cluster string) Workload {
	w = w.clone()
	w.cluster = cluster
	return w
}

// Image sets the container image.
func (w Workload) Image(ref string) Workload {
	w = w.clone()
	w.image = ref
	return w
}

// Command replaces the image entrypoint, like Kubernetes container command. It also drops the
// image CMD. Command() with no values keeps the image entrypoint.
func (w Workload) Command(cmd ...string) Workload {
	w = w.clone()
	w.command = slices.Clone(cmd)
	return w
}

// Args replaces the image CMD and keeps its entrypoint, like Kubernetes container args.
// Args() with no values keeps the image CMD.
func (w Workload) Args(args ...string) Workload {
	w = w.clone()
	w.args = slices.Clone(args)
	return w
}

// Env sets one environment variable of the app container. A second call with the same name
// replaces the value.
func (w Workload) Env(name, value string) Workload {
	w = w.clone()
	i := slices.IndexFunc(w.env, func(e corev1.EnvVar) bool { return e.Name == name })
	if i >= 0 {
		w.env[i].Value = value
		return w
	}
	w.env = append(w.env, corev1.EnvVar{Name: name, Value: value})
	return w
}

// Replicas sets the pod count.
func (w Workload) Replicas(n int32) Workload {
	w = w.clone()
	w.replicas = n
	return w
}

// Port sets the Service port and the container port it forwards to.
func (w Workload) Port(service, target int32) Workload {
	w = w.clone()
	w.servicePort, w.targetPort = service, target
	return w
}

// ServiceAccount sets the identity the pods run as.
func (w Workload) ServiceAccount(name string) Workload {
	w = w.clone()
	w.serviceAccount = name
	return w
}

// Revision picks the Istio control plane of the workload's namespace: the namespace gets
// istio.io/rev=<rev>. The first step that uses a namespace fixes its revision.
func (w Workload) Revision(rev string) Workload {
	w = w.clone()
	w.revision = rev
	return w
}

// ReadyWithin sets how long Deploy waits for the pods. Zero means the default, 2 minutes.
func (w Workload) ReadyWithin(d time.Duration) Workload {
	w = w.clone()
	w.ready = d
	return w
}

// ReadyTimeout returns the pod readiness wait limit: the ReadyWithin value, or the default.
func (w Workload) ReadyTimeout() time.Duration {
	if w.ready == 0 {
		return DefaultReadyWithin
	}
	return w.ready
}

// Name returns the workload name. It is also the Deployment and Service name.
func (w Workload) Name() string { return w.name }

// Namespace returns the logical namespace. Scenario.Namespace gives the real one.
func (w Workload) Namespace() string { return w.ns }

// Cluster returns the cluster set with On, or "" for the default cluster.
func (w Workload) Cluster() string { return w.cluster }

// ServicePort returns the Service port, or 0 when the workload has no Service.
func (w Workload) ServicePort() int32 { return w.servicePort }

// TargetPort returns the container port behind the Service.
func (w Workload) TargetPort() int32 { return w.targetPort }

// RevisionName returns the revision set with Revision, or "".
func (w Workload) RevisionName() string { return w.revision }

// ServiceAccountName returns the service account the pods run as.
func (w Workload) ServiceAccountName() string { return w.serviceAccount }

// Container returns the app container name, for exec. It is not the istio-proxy sidecar.
func (w Workload) Container() string { return w.name }

// Labels returns a copy of the pod labels.
func (w Workload) Labels() map[string]string { return maps.Clone(w.labels) }

// Validate reports every problem with the spec at once.
func (w Workload) Validate() error {
	var errs []error
	check := func(field, value string, maxLen int) {
		if value == "" {
			errs = append(errs, fmt.Errorf("%s is required", field))
			return
		}
		if len(value) > maxLen {
			errs = append(
				errs,
				fmt.Errorf("%s %q is longer than %d characters", field, value, maxLen),
			)
			return
		}
		for _, msg := range validation.IsDNS1123Label(value) {
			errs = append(errs, fmt.Errorf("%s %q: %s", field, value, msg))
		}
	}
	check("name", w.name, validation.DNS1123LabelMaxLength)
	check("namespace", w.ns, maxNamespaceLen)
	check("service account", w.serviceAccount, validation.DNS1123LabelMaxLength)
	if w.image == "" {
		errs = append(errs, errors.New("image is required"))
	}
	for _, msg := range validation.IsValidLabelValue(w.revision) {
		errs = append(errs, fmt.Errorf("revision %q: %s", w.revision, msg))
	}
	if len(w.command) > 0 && w.command[0] == "" {
		errs = append(errs, errors.New("command must not start with an empty string"))
	}
	for _, e := range w.env {
		if e.Name == "" {
			errs = append(errs, errors.New("env needs a name"))
		}
	}
	if w.replicas < 1 {
		errs = append(errs, fmt.Errorf("replicas is %d, want at least 1", w.replicas))
	}
	for field, port := range map[string]int32{
		"service port": w.servicePort,
		"target port":  w.targetPort,
	} {
		if port < 0 || port > 65535 {
			errs = append(errs, fmt.Errorf("%s %d is out of range", field, port))
		}
	}
	if w.ready < 0 {
		errs = append(errs, fmt.Errorf("ready timeout %s must not be negative", w.ready))
	}
	if w.servicePort > 0 && w.targetPort == 0 {
		errs = append(errs, errors.New("a service port needs a target port"))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("workload %q: %w", w.name, err)
	}
	return nil
}

// target is what an action needs to act on one workload.
type target struct {
	cluster string
	ns      string // the scenario's namespace name, with suffix
	client  client.Client
}

// resolve finds the workload's cluster, client and namespace without validating the spec.
func (w Workload) resolve(sc *Scenario) (target, error) {
	if sc == nil {
		return target{}, errors.New("mesh: scenario is nil")
	}
	name, err := sc.clusterOf(w)
	if err != nil {
		return target{}, err
	}
	cl, err := sc.clientFor(name)
	if err != nil {
		return target{}, err
	}
	return target{cluster: name, ns: sc.Namespace(w.ns), client: cl}, nil
}

func deployWorkName(name string) string { return "deploy " + name }

// EnsureNamespace creates the scenario's copy of logicalNS on cluster once and registers its
// deletion inside that work. It labels the namespace with the revision that an earlier step
// claimed, and claims "no revision" when none did. It returns the real namespace name once
// created.
func EnsureNamespace(
	sc *Scenario,
	cluster, logicalNS string,
) (*scenario.Task[string], error) {
	if sc == nil {
		return nil, errors.New("mesh: scenario is nil")
	}
	if cluster == "" {
		if sc.clusters == nil {
			return nil, errors.New("mesh: scenario has no clusters")
		}
		cluster = sc.clusters.Default()
	}
	cl, err := sc.clientFor(cluster)
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("namespace %s (%s)", logicalNS, cluster)
	revision := sc.revisionOf(cluster, logicalNS)
	return scenario.GoOnce(sc.Scenario, name, func(ctx context.Context) (string, error) {
		ns := sc.Namespace(logicalNS)
		sc.Cleanup("delete "+name, func(ctx context.Context) error {
			return kube.DeleteNamespace(ctx, cl, ns)
		})
		if err := kube.CreateNamespace(
			ctx, sc.Logger(), cl, objects.Namespace(ns, sc.Suffix(), sc.RunID(), revision),
		); err != nil {
			return "", err
		}
		return ns, nil
	})
}

// Deploy validates w, resolves its cluster, and starts background work that creates the
// namespace, applies the objects, and waits until the pods are ready. Its Result holds the
// resolved Workload.
func Deploy(sc *Scenario, w Workload) (*scenario.Task[Workload], error) {
	if sc == nil {
		return nil, errors.New("mesh: scenario is nil")
	}
	if err := w.Validate(); err != nil {
		return nil, err
	}
	cluster, err := sc.clusterOf(w)
	if err != nil {
		return nil, err
	}
	cl, err := sc.clientFor(cluster)
	if err != nil {
		return nil, err
	}
	resolved := w.On(cluster)
	workName := deployWorkName(resolved.name)
	if err := sc.claimRevision(cluster, resolved.ns, resolved.revision); err != nil {
		return nil, fmt.Errorf("mesh: workload %q: %w", resolved.name, err)
	}

	res, err := scenario.Go(sc.Scenario, workName, func(ctx context.Context) (Workload, error) {
		nsRes, err := EnsureNamespace(sc, resolved.cluster, resolved.ns)
		if err != nil {
			return Workload{}, err
		}
		ns, err := nsRes.Result(ctx)
		if err != nil {
			return Workload{}, err
		}
		if err := applyWorkload(ctx, sc.Logger(), cl, ns, resolved); err != nil {
			return Workload{}, err
		}
		if err := kube.WaitPodsReady(
			ctx,
			sc.Logger().With("task", workName),
			cl,
			ns,
			resolved.labels,
			resolved.replicas,
			resolved.ReadyTimeout(),
			readyEvery,
		); err != nil {
			return Workload{}, err
		}
		return resolved, nil
	})
	if err != nil {
		return nil, err
	}
	sc.rememberWorkload(resolved)
	return res, nil
}

// ValidateWorkloads checks ws as one batch before any of them starts: each spec, its cluster,
// a name that no other workload in the batch or the scenario has, and the namespace revision
// rule. A step calls it first, so a bad row starts no work.
func ValidateWorkloads(sc *Scenario, ws ...Workload) error {
	if sc == nil {
		return errors.New("mesh: scenario is nil")
	}
	resolved := make([]Workload, 0, len(ws))
	seen := map[string]bool{}
	for _, w := range ws {
		if err := w.Validate(); err != nil {
			return err
		}
		cluster, err := sc.clusterOf(w)
		if err != nil {
			return err
		}
		if _, err := sc.clientFor(cluster); err != nil {
			return err
		}
		if _, err := sc.Workload(w.name); err == nil || seen[w.name] {
			return fmt.Errorf("mesh: workload %q is already in this scenario", w.name)
		}
		seen[w.name] = true
		resolved = append(resolved, w.On(cluster))
	}
	return sc.checkRevisions(resolved)
}

// Find returns the Deploy Result of the named workload. It fails at once when no earlier step
// deployed that workload.
func Find(sc *Scenario, name string) (*scenario.Task[Workload], error) {
	if sc == nil {
		return nil, errors.New("mesh: scenario is nil")
	}
	res, err := scenario.Find[Workload](sc.Scenario, deployWorkName(name))
	if errors.Is(err, scenario.ErrNotFound) {
		return nil, fmt.Errorf("workload %q is not in this scenario: %w", name, err)
	}
	return res, err
}

func applyWorkload(
	ctx context.Context,
	log *slog.Logger,
	cl client.Client,
	ns string,
	w Workload,
) error {
	sa := objects.ServiceAccount(w.serviceAccount, ns)
	if err := kube.Upsert(
		ctx, log, cl, sa, &corev1.ServiceAccount{}, objects.MergeServiceAccount,
	); err != nil {
		return err
	}
	deploy := objects.Deployment(objects.DeploymentSpec{
		Name: w.name, Namespace: ns, Labels: w.labels,
		Container: w.name, Image: w.image, Command: w.command, Args: w.args, Env: w.env,
		TargetPort: w.targetPort, Replicas: w.replicas, ServiceAccountName: w.serviceAccount,
	})
	if err := kube.Upsert(
		ctx, log, cl, deploy, &appsv1.Deployment{}, objects.MergeDeployment,
	); err != nil {
		return err
	}
	svc := objects.Service(w.name, ns, w.labels, w.servicePort, w.targetPort)
	if svc == nil {
		return nil
	}
	return kube.Upsert(ctx, log, cl, svc, &corev1.Service{}, objects.MergeService)
}
