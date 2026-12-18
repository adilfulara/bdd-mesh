package controlplane

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	networkingv1 "istio.io/client-go/pkg/apis/networking/v1"
	securityv1 "istio.io/client-go/pkg/apis/security/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/objects"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

const (
	gatewayNamespace      = "istio-ingress"
	gatewayServiceAccount = "istio-ingress"
)

var gatewayPodSelector = map[string]string{"istio": "ingress"}

type exportChange struct {
	mu         sync.Mutex
	wasMissing bool
	added      []string
}

// Expose starts background work that makes workloadName reachable from the ingress gateway at
// host: it exports the workload's Service to istio-ingress, allows the gateway's identity to
// call the server, and writes a Gateway and VirtualService in the server's namespace.
func Expose(sc *mesh.Scenario, workloadName, host string) error {
	if sc == nil {
		return errors.New("controlplane: scenario is nil")
	}
	if err := mesh.ValidateGatewayHost(host); err != nil {
		return fmt.Errorf("controlplane: %w", err)
	}
	serverRes, err := mesh.Find(sc, workloadName)
	if err != nil {
		return err
	}
	serverW, err := sc.Workload(workloadName)
	if err != nil {
		return err
	}
	if serverW.ServicePort() == 0 {
		return fmt.Errorf("controlplane: server %q has no service port", serverW.Name())
	}
	if len(serverW.Labels()) == 0 {
		return fmt.Errorf("controlplane: server %q has no pod selector labels", serverW.Name())
	}
	if err := requireLab(sc.Clusters(), serverW.Cluster()); err != nil {
		return err
	}

	name := fmt.Sprintf("expose %s at %s", workloadName, host)
	return sc.Go(name, func(ctx context.Context) error {
		server, err := serverRes.Result(ctx)
		if err != nil {
			return err
		}
		if err := requireLab(sc.Clusters(), server.Cluster()); err != nil {
			return err
		}
		serverT, err := resolve(sc, server)
		if err != nil {
			return err
		}
		trustDomain, err := kube.TrustDomain(ctx, serverT.client)
		if err != nil {
			return err
		}

		resName := objects.GatewayResourceName(server.Name(), host)
		principal := objects.Principal(trustDomain, gatewayNamespace, gatewayServiceAccount)
		policy, err := objects.GatewayPolicy(
			resName, serverT.ns, server.Labels(), principal, sc.RunID(),
		)
		if err != nil {
			return err
		}

		var change exportChange
		// Register one cleanup before the first write. Because serverRes.Get already finished,
		// this runs before namespace deletion.
		sc.Cleanup(
			fmt.Sprintf("unexpose %s at %s", workloadName, host),
			func(cleanCtx context.Context) error {
				if err := requireLab(sc.Clusters(), server.Cluster()); err != nil {
					return err
				}
				change.mu.Lock()
				wasMissing := change.wasMissing
				added := slices.Clone(change.added)
				change.mu.Unlock()
				return unexpose(
					cleanCtx,
					serverT.client,
					serverT.ns,
					server.Name(),
					resName,
					wasMissing,
					added,
				)
			},
		)

		if err := exportServiceTo(
			ctx, sc.Logger(), serverT.client, serverT.ns, server.Name(),
			gatewayNamespace, &change,
		); err != nil {
			return err
		}

		if err := kube.UpsertRetrying(
			ctx, sc.Logger(), serverT.client,
			policy, &securityv1.AuthorizationPolicy{}, objects.MergePolicy,
		); err != nil {
			return err
		}

		gw := objects.Gateway(resName, serverT.ns, gatewayPodSelector, host, sc.RunID())
		if err := kube.UpsertRetrying(
			ctx, sc.Logger(), serverT.client,
			gw, &networkingv1.Gateway{}, objects.MergeGateway,
		); err != nil {
			return err
		}

		destHost := fmt.Sprintf("%s.%s.svc.cluster.local", server.Name(), serverT.ns)
		vs := objects.VirtualService(
			resName, serverT.ns, host, serverT.ns+"/"+resName,
			destHost, server.ServicePort(), sc.RunID(),
		)
		return kube.UpsertRetrying(
			ctx, sc.Logger(), serverT.client,
			vs, &networkingv1.VirtualService{}, objects.MergeVirtualService,
		)
	})
}

// exportServiceTo merges "." and targetNS into the Service's networking.istio.io/exportTo
// annotation and records what this call added only after the update succeeds. When the
// annotation is missing, writing ".,istio-ingress" assumes this lab's baseline
// defaultServiceExportTo: ["."], so "." keeps the Service visible in its own namespace.
func exportServiceTo(
	ctx context.Context,
	log *slog.Logger,
	cl client.Client,
	ns, name, targetNS string,
	change *exportChange,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var svc corev1.Service
		if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &svc); err != nil {
			return fmt.Errorf("get service %s/%s: %w", ns, name, err)
		}
		current, hadAnnotation := svc.Annotations[objects.ExportToAnnotation]
		merged, added := objects.MergeExportTo(current, ".", targetNS)
		if len(added) == 0 {
			return nil
		}
		if svc.Annotations == nil {
			svc.Annotations = map[string]string{}
		}
		svc.Annotations[objects.ExportToAnnotation] = merged
		if err := cl.Update(ctx, &svc); err != nil {
			return err
		}
		change.mu.Lock()
		change.wasMissing = !hadAnnotation
		change.added = added
		change.mu.Unlock()
		log.DebugContext(ctx, "applied object",
			"kind", "v1.Service", "namespace", ns, "name", name, "status", "updated")
		return nil
	})
}

func unexpose(
	ctx context.Context,
	cl client.Client,
	ns, serviceName, resName string,
	wasMissing bool,
	added []string,
) error {
	meta := metav1.ObjectMeta{Name: resName, Namespace: ns}
	return errors.Join(
		wrapErr("delete virtual service", kube.DeleteIfExists(
			ctx, cl, &networkingv1.VirtualService{ObjectMeta: meta})),
		wrapErr("delete gateway", kube.DeleteIfExists(
			ctx, cl, &networkingv1.Gateway{ObjectMeta: meta})),
		wrapErr("delete gateway policy", kube.DeleteIfExists(
			ctx, cl, &securityv1.AuthorizationPolicy{ObjectMeta: meta})),
		wrapErr("restore service exportTo", restoreServiceExport(
			ctx, cl, ns, serviceName, wasMissing, added)),
	)
}

func restoreServiceExport(
	ctx context.Context,
	cl client.Client,
	ns, name string,
	wasMissing bool,
	added []string,
) error {
	if len(added) == 0 {
		return nil
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var svc corev1.Service
		err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &svc)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		current, ok := svc.Annotations[objects.ExportToAnnotation]
		if !ok {
			return nil
		}
		remaining := objects.RemoveExportTo(current, added...)
		if remaining == "" && wasMissing {
			delete(svc.Annotations, objects.ExportToAnnotation)
		} else if remaining == current {
			return nil
		} else {
			svc.Annotations[objects.ExportToAnnotation] = remaining
		}
		return cl.Update(ctx, &svc)
	})
}
