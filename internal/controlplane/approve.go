// Package controlplane is a demo stand-in for the control plane under test.
// The mesh framework does not expose it.
package controlplane

import (
	"context"
	"errors"
	"fmt"

	networkingv1 "istio.io/client-go/pkg/apis/networking/v1"
	securityv1 "istio.io/client-go/pkg/apis/security/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/objects"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// Approve starts background work that exports server to client and writes the
// AuthorizationPolicy that lets client call server. Both workloads must already be started in
// sc via mesh.Deploy.
func Approve(sc *mesh.Scenario, clientName, serverName string) error {
	if sc == nil {
		return errors.New("controlplane: scenario is nil")
	}
	if _, err := mesh.Find(sc, clientName); err != nil {
		return err
	}
	serverRes, err := mesh.Find(sc, serverName)
	if err != nil {
		return err
	}
	clientW, err := sc.Workload(clientName)
	if err != nil {
		return err
	}
	serverW, err := sc.Workload(serverName)
	if err != nil {
		return err
	}
	if serverW.ServicePort() == 0 {
		return fmt.Errorf("controlplane: server %q has no service port", serverW.Name())
	}
	if err := requireLab(sc.Clusters(), clientW.Cluster(), serverW.Cluster()); err != nil {
		return err
	}

	// Ensure the namespaces in the step itself, so their revision claims follow step order.
	serverNSRes, err := mesh.EnsureNamespace(sc, serverW.Cluster(), serverW.Namespace())
	if err != nil {
		return err
	}
	serverOnClientNSRes, err := mesh.EnsureNamespace(sc, clientW.Cluster(), serverW.Namespace())
	if err != nil {
		return err
	}
	clientNSRes, err := mesh.EnsureNamespace(sc, clientW.Cluster(), clientW.Namespace())
	if err != nil {
		return err
	}

	name := fmt.Sprintf("approve %s -> %s", clientName, serverName)
	return sc.Go(name, func(ctx context.Context) error {
		serverNS, err := serverNSRes.Result(ctx)
		if err != nil {
			return err
		}
		serverOnClientNS, err := serverOnClientNSRes.Result(ctx)
		if err != nil {
			return err
		}
		clientNS, err := clientNSRes.Result(ctx)
		if err != nil {
			return err
		}

		// Register revoke after all three namespaces exist so revoke runs before namespace deletion.
		sc.Cleanup(
			fmt.Sprintf("revoke %s -> %s", clientName, serverName),
			func(ctx context.Context) error {
				return revoke(ctx, sc, clientW, serverW)
			},
		)
		return scenario.Parallel(
			ctx,
			func(ctx context.Context) error {
				return allowCall(ctx, sc, clientW, serverW, serverNS, clientNS)
			},
			func(ctx context.Context) error {
				return makeReachable(ctx, sc, clientW, serverRes, serverOnClientNS, clientNS)
			},
		)
	})
}

// allowCall writes the AuthorizationPolicy on the server's cluster, in the server's namespace.
// It does not wait for the server's pods to be Ready.
func allowCall(
	ctx context.Context,
	sc *mesh.Scenario,
	clientW, serverW mesh.Workload,
	serverNS, clientNS string,
) error {
	if err := requireLab(sc.Clusters(), clientW.Cluster(), serverW.Cluster()); err != nil {
		return err
	}
	serverT, err := resolve(sc, serverW)
	if err != nil {
		return err
	}
	clientT, err := resolve(sc, clientW)
	if err != nil {
		return err
	}
	trustDomain, err := kube.TrustDomain(ctx, clientT.client)
	if err != nil {
		return err
	}
	principal := objects.Principal(trustDomain, clientNS, clientW.ServiceAccountName())
	policy := objects.AuthorizationPolicy(clientW.Name(), serverW.Name(), serverNS, principal)
	return kube.UpsertRetrying(
		ctx,
		sc.Logger(),
		serverT.client,
		policy,
		&securityv1.AuthorizationPolicy{},
		objects.MergePolicy,
	)
}

// makeReachable writes the ServiceEntry and WorkloadEntry on the client's cluster, in the
// server's namespace, after the server's deploy finishes and provides a Ready pod IP.
func makeReachable(
	ctx context.Context,
	sc *mesh.Scenario,
	clientW mesh.Workload,
	serverRes *scenario.Task[mesh.Workload],
	serverOnClientNS, clientNS string,
) error {
	if err := requireLab(sc.Clusters(), clientW.Cluster()); err != nil {
		return err
	}
	server, err := serverRes.Result(ctx)
	if err != nil {
		return err
	}
	if err := requireLab(sc.Clusters(), clientW.Cluster(), server.Cluster()); err != nil {
		return err
	}
	clientT, err := resolve(sc, clientW)
	if err != nil {
		return err
	}
	serverT, err := resolve(sc, server)
	if err != nil {
		return err
	}
	pod, err := kube.ReadyPod(
		ctx,
		serverT.client,
		serverT.ns,
		server.Name(),
		server.Labels(),
	)
	if err != nil {
		return err
	}
	if pod.Status.PodIP == "" {
		return fmt.Errorf("pod %s has no IP", pod.Name)
	}
	svcEntry := objects.ServiceEntry(
		server.Name(),
		serverOnClientNS,
		clientNS,
		server.ServicePort(),
	)
	if err := kube.UpsertRetrying(
		ctx,
		sc.Logger(),
		clientT.client,
		svcEntry,
		&networkingv1.ServiceEntry{},
		objects.MergeServiceEntry,
	); err != nil {
		return err
	}
	workEntry := objects.WorkloadEntry(
		server.Name(), serverOnClientNS, pod.Status.PodIP, pod.Labels,
		server.ServiceAccountName(), server.TargetPort(),
	)
	return kube.UpsertRetrying(
		ctx,
		sc.Logger(),
		clientT.client,
		workEntry,
		&networkingv1.WorkloadEntry{},
		objects.MergeWorkloadEntry,
	)
}

// revoke deletes the AuthorizationPolicy on the server's cluster and the ServiceEntry and
// WorkloadEntry on the client's cluster. Objects already gone count as deleted.
func revoke(ctx context.Context, sc *mesh.Scenario, clientW, serverW mesh.Workload) error {
	if err := requireLab(sc.Clusters(), clientW.Cluster(), serverW.Cluster()); err != nil {
		return err
	}
	clientT, err := resolve(sc, clientW)
	if err != nil {
		return err
	}
	serverT, err := resolve(sc, serverW)
	if err != nil {
		return err
	}
	meta := metav1.ObjectMeta{Name: serverW.Name(), Namespace: serverT.ns}
	policy := objects.AuthorizationPolicy(clientW.Name(), serverW.Name(), serverT.ns, "")
	return errors.Join(
		wrapErr("delete policy", kube.DeleteIfExists(ctx, serverT.client, policy)),
		wrapErr("delete service entry", kube.DeleteIfExists(
			ctx, clientT.client, &networkingv1.ServiceEntry{ObjectMeta: meta})),
		wrapErr("delete workload entry", kube.DeleteIfExists(
			ctx, clientT.client, &networkingv1.WorkloadEntry{ObjectMeta: meta})),
	)
}

// wrapErr adds context to err. It returns nil for a nil err.
func wrapErr(what string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", what, err)
}

// target is what an action needs to act on one workload.
type target struct {
	ns     string // the scenario's namespace name, with suffix
	client client.Client
}

// requireLab refuses any cluster not marked "lab: true" in clusters.yaml.
func requireLab(cs *mesh.Clusters, clusters ...string) error {
	if cs == nil {
		return errors.New("mesh: scenario has no clusters")
	}
	seen := map[string]bool{}
	for _, name := range clusters {
		if name == "" {
			name = cs.Default()
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		if !cs.IsLab(name) {
			return fmt.Errorf(
				"cluster %q is not a lab cluster: "+
					"the control-plane stand-in writes mesh policy "+
					`and runs only on clusters marked "lab: true" in clusters.yaml`,
				name,
			)
		}
	}
	return nil
}

// resolve finds the client and namespace of the workload's cluster. A workload with no
// cluster runs on the default cluster.
func resolve(sc *mesh.Scenario, w mesh.Workload) (target, error) {
	if sc == nil {
		return target{}, errors.New("controlplane: scenario is nil")
	}
	cs := sc.Clusters()
	if cs == nil {
		return target{}, errors.New("mesh: scenario has no clusters")
	}
	cluster := w.Cluster()
	if cluster == "" {
		cluster = cs.Default()
	}
	cl, err := cs.Get(cluster)
	if err != nil {
		return target{}, err
	}
	return target{ns: sc.Namespace(w.Namespace()), client: cl}, nil
}
