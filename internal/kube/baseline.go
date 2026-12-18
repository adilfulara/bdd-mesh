package kube

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"
	securityapi "istio.io/api/security/v1beta1"
	typev1beta1 "istio.io/api/type/v1beta1"
	securityv1 "istio.io/client-go/pkg/apis/security/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

const (
	istioNamespace = "istio-system"
	meshConfigMap  = "istio"
)

// DefaultTrustDomain is the trust domain Istio uses when meshConfig sets none.
const DefaultTrustDomain = "cluster.local"

// meshConfig holds the meshConfig fields the baseline reads.
type meshConfig struct {
	OutboundTrafficPolicy struct {
		Mode string `json:"mode"`
	} `json:"outboundTrafficPolicy"`
	DefaultServiceExportTo []string `json:"defaultServiceExportTo"`
	DefaultConfig          struct {
		ProxyMetadata map[string]string `json:"proxyMetadata"`
	} `json:"defaultConfig"`
	TrustDomain string `json:"trustDomain"`
}

// finding is one baseline setting that is wrong.
type finding struct{ setting, want, got string }

func (f finding) String() string {
	return fmt.Sprintf("%s: want %s, got %s", f.setting, f.want, f.got)
}

// CheckBaseline checks the five platform baseline settings on one cluster. It returns the
// cluster's trust domain, empty when the mesh config could not be read, and one line for
// each wrong setting.
func CheckBaseline(ctx context.Context, c client.Client) (string, []string, error) {
	mc, err := readMeshConfig(ctx, c)
	if err != nil {
		return "", nil, err
	}
	td := mc.trustDomain()
	findings := checkMeshConfig(mc)
	denyAll, err := checkDenyAll(ctx, c)
	if err != nil {
		return td, nil, err
	}
	strict, err := checkStrictMTLS(ctx, c)
	if err != nil {
		return td, nil, err
	}
	findings = append(findings, denyAll...)
	findings = append(findings, strict...)
	lines := make([]string, len(findings))
	for i, f := range findings {
		lines[i] = f.String()
	}
	return td, lines, nil
}

// trustDomain returns the configured trust domain, or the Istio default when none is set.
func (mc meshConfig) trustDomain() string {
	if mc.TrustDomain == "" {
		return DefaultTrustDomain
	}
	return mc.TrustDomain
}

// TrustDomain returns the mesh trust domain of one cluster, read from its mesh config.
func TrustDomain(ctx context.Context, c client.Client) (string, error) {
	mc, err := readMeshConfig(ctx, c)
	if err != nil {
		return "", err
	}
	return mc.trustDomain(), nil
}

func readMeshConfig(ctx context.Context, cl client.Client) (meshConfig, error) {
	var cm corev1.ConfigMap
	key := client.ObjectKey{Namespace: istioNamespace, Name: meshConfigMap}
	if err := cl.Get(ctx, key, &cm); err != nil {
		return meshConfig{}, fmt.Errorf("get configmap %s/%s: %w", key.Namespace, key.Name, err)
	}
	var mc meshConfig
	if err := yaml.Unmarshal([]byte(cm.Data["mesh"]), &mc); err != nil {
		return meshConfig{}, fmt.Errorf("parse mesh config: %w", err)
	}
	return mc, nil
}

// checkMeshConfig judges the three meshConfig settings.
func checkMeshConfig(mc meshConfig) []finding {
	var out []finding
	if got := orUnset(mc.OutboundTrafficPolicy.Mode); got != "REGISTRY_ONLY" {
		out = append(out, finding{"outboundTrafficPolicy.mode", "REGISTRY_ONLY", got})
	}
	if !slices.Equal(mc.DefaultServiceExportTo, []string{"."}) {
		got := "unset"
		if mc.DefaultServiceExportTo != nil {
			got = fmt.Sprintf("%q", mc.DefaultServiceExportTo)
		}
		out = append(out, finding{"defaultServiceExportTo", `["."]`, got})
	}
	if got := orUnset(mc.DefaultConfig.ProxyMetadata["ISTIO_META_DNS_CAPTURE"]); got != "true" {
		out = append(out, finding{"ISTIO_META_DNS_CAPTURE", "true", got})
	}
	return out
}

func orUnset(s string) string {
	if s == "" {
		return "unset"
	}
	return s
}

// checkDenyAll wants one AuthorizationPolicy with an empty spec in istio-system.
func checkDenyAll(ctx context.Context, cl client.Client) ([]finding, error) {
	var list securityv1.AuthorizationPolicyList
	if err := cl.List(ctx, &list, client.InNamespace(istioNamespace)); err != nil {
		return nil, fmt.Errorf("list AuthorizationPolicy: %w", err)
	}
	for i := range list.Items {
		if proto.Size(&list.Items[i].Spec) == 0 {
			return nil, nil
		}
	}
	return []finding{{"deny-all AuthorizationPolicy", "present", "missing"}}, nil
}

// checkStrictMTLS wants one mesh-wide STRICT PeerAuthentication in istio-system:
// no selector labels and no port-level overrides.
func checkStrictMTLS(ctx context.Context, cl client.Client) ([]finding, error) {
	var list securityv1.PeerAuthenticationList
	if err := cl.List(ctx, &list, client.InNamespace(istioNamespace)); err != nil {
		return nil, fmt.Errorf("list PeerAuthentication: %w", err)
	}
	for i := range list.Items {
		if isMeshWideStrict(&list.Items[i].Spec) {
			return nil, nil
		}
	}
	return []finding{{"STRICT PeerAuthentication", "present", "missing"}}, nil
}

func isMeshWideStrict(spec *securityapi.PeerAuthentication) bool {
	var sel *typev1beta1.WorkloadSelector = spec.Selector
	return len(sel.GetMatchLabels()) == 0 &&
		len(spec.PortLevelMtls) == 0 &&
		spec.Mtls.GetMode() == securityapi.PeerAuthentication_MutualTLS_STRICT
}
