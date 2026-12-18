package controlplane

import (
	"strings"
	"testing"

	securityapi "istio.io/api/security/v1beta1"
	typev1beta1 "istio.io/api/type/v1beta1"
	securityv1 "istio.io/client-go/pkg/apis/security/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// Where the baseline objects live, as the fake cluster must hold them.
const (
	istioNamespace = "istio-system"
	meshConfigMap  = "istio"
)

const goodMesh = `
outboundTrafficPolicy:
  mode: REGISTRY_ONLY
defaultServiceExportTo: ["."]
defaultConfig:
  proxyMetadata:
    ISTIO_META_DNS_CAPTURE: "true"
`

func meshConfigMapObj(meshYAML string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: istioNamespace, Name: meshConfigMap},
		Data:       map[string]string{"mesh": meshYAML},
	}
}

func denyAll() *securityv1.AuthorizationPolicy {
	return &securityv1.AuthorizationPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: istioNamespace, Name: "deny-all"},
	}
}

func strictPeerAuth(mutate func(*securityv1.PeerAuthentication)) *securityv1.PeerAuthentication {
	pa := &securityv1.PeerAuthentication{
		ObjectMeta: metav1.ObjectMeta{Namespace: istioNamespace, Name: "default"},
		Spec: securityapi.PeerAuthentication{
			Mtls: &securityapi.PeerAuthentication_MutualTLS{
				Mode: securityapi.PeerAuthentication_MutualTLS_STRICT,
			},
		},
	}
	if mutate != nil {
		mutate(pa)
	}
	return pa
}

func goodObjs() []client.Object {
	return []client.Object{meshConfigMapObj(goodMesh), denyAll(), strictPeerAuth(nil)}
}

func TestVerifyBaselinePasses(t *testing.T) {
	cs := testClusters(t, goodObjs()...)
	if err := VerifyBaseline(t.Context(), cs); err != nil {
		t.Fatalf("want pass, got %v", err)
	}
}

func TestVerifyBaselineAllowsNonLabCluster(t *testing.T) {
	cs, err := mesh.NewClusters(
		"shared",
		map[string]client.Client{"shared": fakeClient(t, goodObjs()...)},
	)
	if err != nil {
		t.Fatal(err)
	}
	if cs.IsLab("shared") {
		t.Fatal("shared cluster must not be lab")
	}
	if err := VerifyBaseline(t.Context(), cs); err != nil {
		t.Fatalf("VerifyBaseline on non-lab cluster: %v", err)
	}
}

func TestVerifyBaselineFailures(t *testing.T) {
	tests := []struct {
		name string
		objs []client.Object
		want []string // every substring the error must hold
	}{
		{
			name: "outbound policy missing",
			objs: []client.Object{
				meshConfigMapObj(strings.Replace(goodMesh, "REGISTRY_ONLY", "ALLOW_ANY", 1)),
				denyAll(),
				strictPeerAuth(nil),
			},
			want: []string{
				`cluster "cluster-1"`,
				"outboundTrafficPolicy.mode: want REGISTRY_ONLY, got ALLOW_ANY",
			},
		},
		{
			name: "export to unset",
			objs: []client.Object{
				meshConfigMapObj(strings.Replace(goodMesh, `defaultServiceExportTo: ["."]`, "", 1)),
				denyAll(),
				strictPeerAuth(nil),
			},
			want: []string{`defaultServiceExportTo: want ["."], got unset`},
		},
		{
			name: "export to wrong",
			objs: []client.Object{
				meshConfigMapObj(strings.Replace(goodMesh, `["."]`, `["*"]`, 1)),
				denyAll(),
				strictPeerAuth(nil),
			},
			want: []string{`defaultServiceExportTo: want ["."], got ["*"]`},
		},
		{
			name: "dns capture off",
			objs: []client.Object{
				meshConfigMapObj(strings.Replace(goodMesh, `"true"`, `"false"`, 1)),
				denyAll(),
				strictPeerAuth(nil),
			},
			want: []string{"ISTIO_META_DNS_CAPTURE: want true, got false"},
		},
		{
			name: "no deny-all",
			objs: []client.Object{meshConfigMapObj(goodMesh), strictPeerAuth(nil)},
			want: []string{"deny-all AuthorizationPolicy: want present, got missing"},
		},
		{
			name: "policy has rules so it is not deny-all",
			objs: []client.Object{
				meshConfigMapObj(goodMesh),
				strictPeerAuth(nil),
				&securityv1.AuthorizationPolicy{
					ObjectMeta: metav1.ObjectMeta{Namespace: istioNamespace, Name: "allow-x"},
					Spec: securityapi.AuthorizationPolicy{
						Action: securityapi.AuthorizationPolicy_ALLOW,
						Rules:  []*securityapi.Rule{{}},
					},
				},
			},
			want: []string{"deny-all AuthorizationPolicy: want present, got missing"},
		},
		{
			name: "deny-all in wrong namespace",
			objs: []client.Object{
				meshConfigMapObj(goodMesh),
				strictPeerAuth(nil),
				&securityv1.AuthorizationPolicy{
					ObjectMeta: metav1.ObjectMeta{Namespace: "other", Name: "deny-all"},
				},
			},
			want: []string{"deny-all AuthorizationPolicy: want present, got missing"},
		},
		{
			name: "no peer authentication",
			objs: []client.Object{meshConfigMapObj(goodMesh), denyAll()},
			want: []string{"STRICT PeerAuthentication: want present, got missing"},
		},
		{
			name: "peer authentication permissive",
			objs: []client.Object{
				meshConfigMapObj(goodMesh),
				denyAll(),
				strictPeerAuth(func(pa *securityv1.PeerAuthentication) {
					pa.Spec.Mtls.Mode = securityapi.PeerAuthentication_MutualTLS_PERMISSIVE
				}),
			},
			want: []string{"STRICT PeerAuthentication: want present, got missing"},
		},
		{
			name: "peer authentication has a selector",
			objs: []client.Object{
				meshConfigMapObj(goodMesh),
				denyAll(),
				strictPeerAuth(func(pa *securityv1.PeerAuthentication) {
					pa.Spec.Selector = &typev1beta1.WorkloadSelector{
						MatchLabels: map[string]string{"app": "x"},
					}
				}),
			},
			want: []string{"STRICT PeerAuthentication: want present, got missing"},
		},
		{
			name: "peer authentication has port-level mtls",
			objs: []client.Object{
				meshConfigMapObj(goodMesh),
				denyAll(),
				strictPeerAuth(func(pa *securityv1.PeerAuthentication) {
					pa.Spec.PortLevelMtls = map[uint32]*securityapi.PeerAuthentication_MutualTLS{
						8080: {Mode: securityapi.PeerAuthentication_MutualTLS_DISABLE},
					}
				}),
			},
			want: []string{"STRICT PeerAuthentication: want present, got missing"},
		},
		{
			name: "every setting fails and all are listed",
			objs: []client.Object{meshConfigMapObj("{}")},
			want: []string{
				"outboundTrafficPolicy.mode: want REGISTRY_ONLY, got unset",
				`defaultServiceExportTo: want ["."], got unset`,
				"ISTIO_META_DNS_CAPTURE: want true, got unset",
				"deny-all AuthorizationPolicy",
				"STRICT PeerAuthentication",
			},
		},
		{
			name: "mesh configmap missing",
			objs: []client.Object{denyAll(), strictPeerAuth(nil)},
			want: []string{`cluster "cluster-1"`, "get configmap istio-system/istio"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := VerifyBaseline(t.Context(), testClusters(t, tt.objs...))
			if err == nil {
				t.Fatal("want error, got nil")
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q lacks %q", err, w)
				}
			}
		})
	}
}

func TestVerifyBaselineNamesEveryFailingCluster(t *testing.T) {
	bad := fakeClient(t, meshConfigMapObj("{}"))
	good := fakeClient(t, goodObjs()...)
	cs, err := mesh.NewClusters("a", map[string]client.Client{"a": bad, "b": good, "c": bad})
	if err != nil {
		t.Fatal(err)
	}

	err = VerifyBaseline(t.Context(), cs)
	if err == nil {
		t.Fatal("want error, got nil")
	}
	for _, name := range []string{`cluster "a"`, `cluster "c"`} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error lacks %s: %v", name, err)
		}
	}
	if strings.Contains(err.Error(), `cluster "b"`) {
		t.Errorf("error names the good cluster: %v", err)
	}
}
