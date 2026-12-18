package objects

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	networkingapi "istio.io/api/networking/v1alpha3"
	securityapi "istio.io/api/security/v1beta1"
	typev1beta1 "istio.io/api/type/v1beta1"
	networkingv1 "istio.io/client-go/pkg/apis/networking/v1"
	securityv1 "istio.io/client-go/pkg/apis/security/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// ExportToAnnotation controls which namespaces can see a Kubernetes Service in Istio.
	ExportToAnnotation = "networking.istio.io/exportTo"

	exportLabel        = "mesh.lab/export"
	exportPortName     = "http-mesh"
	gatewayNamespace   = "istio-ingress"
	gatewayHTTPPort    = 80
	maxResourceNameLen = 63
	nameHashBytes      = 4 // 8 hex chars
)

// ServiceEntry returns the entry that shows the server in ns to the client namespace.
func ServiceEntry(server, ns, clientNS string, servicePort int32) *networkingv1.ServiceEntry {
	return &networkingv1.ServiceEntry{
		ObjectMeta: metav1.ObjectMeta{Name: server, Namespace: ns},
		Spec: networkingapi.ServiceEntry{
			Hosts:      []string{fmt.Sprintf("%s.%s.svc.cluster.local", server, ns)},
			ExportTo:   []string{clientNS},
			Location:   networkingapi.ServiceEntry_MESH_INTERNAL,
			Resolution: networkingapi.ServiceEntry_STATIC,
			Ports: []*networkingapi.ServicePort{{
				Name:     exportPortName,
				Number:   uint32(servicePort),
				Protocol: "HTTP",
			}},
			WorkloadSelector: &networkingapi.WorkloadSelector{
				Labels: map[string]string{exportLabel: server},
			},
		},
	}
}

// WorkloadEntry returns the entry that points the ServiceEntry at the server pod's IP.
func WorkloadEntry(
	server, ns, ip string,
	podLabels map[string]string,
	serviceAccount string,
	targetPort int32,
) *networkingv1.WorkloadEntry {
	labels := maps.Clone(podLabels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[exportLabel] = server
	return &networkingv1.WorkloadEntry{
		ObjectMeta: metav1.ObjectMeta{Name: server, Namespace: ns},
		Spec: networkingapi.WorkloadEntry{
			Address:        ip,
			Labels:         labels,
			ServiceAccount: serviceAccount,
			Ports:          map[string]uint32{exportPortName: uint32(targetPort)},
		},
	}
}

// AuthorizationPolicy returns a policy that lets the principal call the server's pods.
func AuthorizationPolicy(client, server, ns, principal string) *securityv1.AuthorizationPolicy {
	return &securityv1.AuthorizationPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("allow-%s-to-%s", client, server),
			Namespace: ns,
		},
		Spec: securityapi.AuthorizationPolicy{
			Selector: &typev1beta1.WorkloadSelector{
				MatchLabels: map[string]string{"app": server},
			},
			Action: securityapi.AuthorizationPolicy_ALLOW,
			Rules: []*securityapi.Rule{{
				From: []*securityapi.Rule_From{{
					Source: &securityapi.Source{Principals: []string{principal}},
				}},
			}},
		},
	}
}

// GatewayPolicy returns an AuthorizationPolicy that lets principal call pods matching selector.
// An empty selector is refused because it would allow traffic to every workload in ns. When
// runID is non-empty, it carries the mesh.lab/run label.
func GatewayPolicy(
	name, ns string,
	selector map[string]string,
	principal, runID string,
) (*securityv1.AuthorizationPolicy, error) {
	if len(selector) == 0 {
		return nil, fmt.Errorf("gateway policy %s/%s: pod selector must not be empty", ns, name)
	}
	return &securityv1.AuthorizationPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    runLabels(runID),
		},
		Spec: securityapi.AuthorizationPolicy{
			Selector: &typev1beta1.WorkloadSelector{
				MatchLabels: maps.Clone(selector),
			},
			Action: securityapi.AuthorizationPolicy_ALLOW,
			Rules: []*securityapi.Rule{{
				From: []*securityapi.Rule_From{{
					Source: &securityapi.Source{Principals: []string{principal}},
				}},
			}},
		},
	}, nil
}

// Gateway returns an HTTP port 80 Gateway in ns selecting the gateway pods and binding only
// VirtualServices from ns for host ("./<host>"). When runID is non-empty, it carries
// mesh.lab/run.
func Gateway(
	name, ns string,
	selector map[string]string,
	host, runID string,
) *networkingv1.Gateway {
	return &networkingv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    runLabels(runID),
		},
		Spec: networkingapi.Gateway{
			Selector: maps.Clone(selector),
			Servers: []*networkingapi.Server{{
				Port: &networkingapi.Port{
					Number:   gatewayHTTPPort,
					Name:     "http",
					Protocol: "HTTP",
				},
				Hosts: []string{"./" + host},
			}},
		},
	}
}

// VirtualService returns a VirtualService in ns that routes host from gateway to destHost on
// destPort, exported to its own namespace and istio-ingress. When runID is non-empty, it
// carries mesh.lab/run.
func VirtualService(
	name, ns, host, gateway, destHost string,
	destPort int32,
	runID string,
) *networkingv1.VirtualService {
	return &networkingv1.VirtualService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    runLabels(runID),
		},
		Spec: networkingapi.VirtualService{
			Hosts:    []string{host},
			Gateways: []string{gateway},
			ExportTo: []string{".", gatewayNamespace},
			Http: []*networkingapi.HTTPRoute{{
				Route: []*networkingapi.HTTPRouteDestination{{
					Destination: &networkingapi.Destination{
						Host: destHost,
						Port: &networkingapi.PortSelector{Number: uint32(destPort)},
					},
				}},
			}},
		},
	}
}

// GatewayResourceName returns a readable name "<server>-gateway-<slug>-<hash>" cut to fit 63
// characters with no trailing '-'. The 8-hex-character hash of server+"\x00"+host ensures
// different hosts never share a name.
func GatewayResourceName(server, host string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(host) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	sum := sha256.Sum256([]byte(server + "\x00" + host))
	hash := hex.EncodeToString(sum[:nameHashBytes])
	maxPrefix := maxResourceNameLen - 1 - len(hash)

	prefix := server + "-gateway-" + b.String()
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	prefix = strings.TrimRight(prefix, "-")
	if prefix == "" {
		return hash
	}
	return prefix + "-" + hash
}

// MergeExportTo adds each missing namespace to a comma-separated networking.istio.io/exportTo
// annotation value and reports which entries were added. If current already contains "*", it
// makes no change because the Service is already visible everywhere.
func MergeExportTo(current string, namespaces ...string) (string, []string) {
	var existing []string
	for part := range strings.SplitSeq(current, ",") {
		part = strings.TrimSpace(part)
		if part != "" && !slices.Contains(existing, part) {
			existing = append(existing, part)
		}
	}
	if slices.Contains(existing, "*") {
		return current, nil
	}
	out := slices.Clone(existing)
	var added []string
	for _, ns := range namespaces {
		ns = strings.TrimSpace(ns)
		if ns != "" && !slices.Contains(out, ns) {
			out = append(out, ns)
			added = append(added, ns)
		}
	}
	if len(added) == 0 {
		return current, nil
	}
	return strings.Join(out, ","), added
}

// RemoveExportTo removes each entry in remove from a comma-separated
// networking.istio.io/exportTo annotation value, keeping all other entries in order.
func RemoveExportTo(current string, remove ...string) string {
	var out []string
	for part := range strings.SplitSeq(current, ",") {
		part = strings.TrimSpace(part)
		if part != "" && !slices.Contains(remove, part) {
			out = append(out, part)
		}
	}
	return strings.Join(out, ",")
}

func runLabels(runID string) map[string]string {
	if runID == "" {
		return nil
	}
	return map[string]string{RunLabel: runID}
}

func mergeLabels(existing, desired map[string]string) map[string]string {
	if len(desired) == 0 {
		return existing
	}
	if existing == nil {
		return maps.Clone(desired)
	}
	maps.Copy(existing, desired)
	return existing
}

// Principal is the SPIFFE identity without the "spiffe://" prefix, as AuthorizationPolicy expects.
func Principal(trustDomain, ns, serviceAccount string) string {
	return fmt.Sprintf("%s/ns/%s/sa/%s", trustDomain, ns, serviceAccount)
}

// MergeServiceEntry takes the desired spec and keeps every namespace already in exportTo,
// so a second client adds its namespace and the first keeps its view.
func MergeServiceEntry(existing, desired *networkingv1.ServiceEntry) {
	exportTo := append(slices.Clone(existing.Spec.ExportTo), desired.Spec.ExportTo...)
	slices.Sort(exportTo)
	exportTo = slices.Compact(exportTo)
	copySpec(&existing.Spec, &desired.Spec)
	existing.Spec.ExportTo = exportTo
}

// MergeWorkloadEntry replaces the spec, so a restarted server gets its new IP.
func MergeWorkloadEntry(existing, desired *networkingv1.WorkloadEntry) {
	copySpec(&existing.Spec, &desired.Spec)
}

// MergePolicy merges labels into existing and replaces the spec.
func MergePolicy(existing, desired *securityv1.AuthorizationPolicy) {
	existing.Labels = mergeLabels(existing.Labels, desired.Labels)
	copySpec(&existing.Spec, &desired.Spec)
}

// MergeGateway merges labels into existing and replaces the spec.
func MergeGateway(existing, desired *networkingv1.Gateway) {
	existing.Labels = mergeLabels(existing.Labels, desired.Labels)
	copySpec(&existing.Spec, &desired.Spec)
}

// MergeVirtualService merges labels into existing and replaces the spec.
func MergeVirtualService(existing, desired *networkingv1.VirtualService) {
	existing.Labels = mergeLabels(existing.Labels, desired.Labels)
	copySpec(&existing.Spec, &desired.Spec)
}

// copySpec overwrites dst with a deep copy of src.
func copySpec[M proto.Message](dst, src M) {
	proto.Reset(dst)
	proto.Merge(dst, src)
}
