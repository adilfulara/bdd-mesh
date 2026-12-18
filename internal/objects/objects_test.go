package objects

import (
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
	networkingapi "istio.io/api/networking/v1alpha3"
	securityapi "istio.io/api/security/v1beta1"
	typev1beta1 "istio.io/api/type/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

func TestNamespaceHasInjectionAndScenarioLabels(t *testing.T) {
	ns := Namespace("ns-server-a1b2", "a1b2", "", "")
	if ns.Name != "ns-server-a1b2" || ns.Labels[injectionLabel] != "enabled" ||
		ns.Labels[ScenarioLabel] != "a1b2" {
		t.Errorf("namespace = %+v", ns.ObjectMeta)
	}
	if _, hasRun := ns.Labels[RunLabel]; hasRun {
		t.Errorf("empty runID must not set %s: %v", RunLabel, ns.Labels)
	}

	withRun := Namespace("ns-server-a1b2", "a1b2", "ci-42", "")
	if withRun.Labels[RunLabel] != "ci-42" {
		t.Errorf("run label = %q, want ci-42", withRun.Labels[RunLabel])
	}
}

func TestNamespaceRevisionReplacesInjectionLabel(t *testing.T) {
	ns := Namespace("ns-server-a1b2", "a1b2", "", "stable")
	if ns.Labels[revisionLabel] != "stable" {
		t.Errorf("revision label = %q, want stable", ns.Labels[revisionLabel])
	}
	if _, has := ns.Labels[injectionLabel]; has {
		t.Errorf("istio-injection wins over istio.io/rev, so it must be absent: %v", ns.Labels)
	}
}

func TestDeploymentMatchesEchoServerManifest(t *testing.T) {
	d := Deployment(DeploymentSpec{
		Name: "echo", Namespace: "ns", Labels: map[string]string{"app": "echo"},
		Container: "echo", Image: "img", TargetPort: 8080, Replicas: 1, ServiceAccountName: "echo",
	})
	pod := d.Spec.Template
	c := pod.Spec.Containers[0]
	for field, ok := range map[string]bool{
		"replicas":        *d.Spec.Replicas == 1,
		"selector":        d.Spec.Selector.MatchLabels["app"] == "echo",
		"pod label":       pod.Labels["app"] == "echo",
		"service account": pod.Spec.ServiceAccountName == "echo",
		"container name":  c.Name == "echo",
		"image":           c.Image == "img",
		"port":            len(c.Ports) == 1 && c.Ports[0].ContainerPort == 8080,
		"command":         len(c.Command) == 0,
	} {
		if !ok {
			t.Errorf("deployment %s does not match the hand-applied manifest", field)
		}
	}
}

func TestDeploymentWithoutPortHasNoContainerPort(t *testing.T) {
	d := Deployment(DeploymentSpec{
		Name: "curl", Namespace: "ns", Container: "curl", Command: []string{"/bin/sleep", "infinity"},
		Replicas: 1,
	})
	c := d.Spec.Template.Spec.Containers[0]
	if len(c.Ports) != 0 || !slices.Equal(c.Command, []string{"/bin/sleep", "infinity"}) {
		t.Errorf("container = %+v", c)
	}
}

func TestBuildersCopyLabels(t *testing.T) {
	labels := map[string]string{"app": "echo"}
	d := Deployment(DeploymentSpec{Name: "echo", Labels: labels})
	svc := Service("echo", "ns", labels, 8000, 8080)
	labels["app"] = "changed"
	if d.Labels["app"] != "echo" || d.Spec.Selector.MatchLabels["app"] != "echo" ||
		svc.Spec.Selector["app"] != "echo" {
		t.Error("an object shares its label map with the caller")
	}
}

func TestServiceNeedsAPort(t *testing.T) {
	if Service("curl", "ns", nil, 0, 0) != nil {
		t.Error("want nil Service without a port")
	}
	p := Service("echo", "ns", map[string]string{"app": "echo"}, 8000, 8080).Spec.Ports[0]
	if p.Name != "http" || p.Port != 8000 || p.TargetPort.IntValue() != 8080 {
		t.Errorf("port = %+v", p)
	}
}

func TestMergeServiceKeepsClusterIP(t *testing.T) {
	existing := &corev1.Service{Spec: corev1.ServiceSpec{ClusterIP: "10.0.0.1"}}
	MergeService(existing, Service("echo", "ns", map[string]string{"app": "echo"}, 9000, 8080))
	if existing.Spec.ClusterIP != "10.0.0.1" || existing.Spec.Ports[0].Port != 9000 {
		t.Errorf("service = %+v", existing.Spec)
	}
}

func TestServiceEntryAndWorkloadEntryShareTheExportLabel(t *testing.T) {
	se := ServiceEntry("echo", "ns-server-a1b2", "ns-client-a1b2", 8000)
	we := WorkloadEntry(
		"echo",
		"ns-server-a1b2",
		"10.1.2.3",
		map[string]string{"app": "echo"},
		"echo",
		8080,
	)
	if se.Spec.WorkloadSelector.Labels[exportLabel] != "echo" ||
		we.Spec.Labels[exportLabel] != "echo" {
		t.Errorf("export label: se %v, we %v", se.Spec.WorkloadSelector.Labels, we.Spec.Labels)
	}
	if we.Spec.Labels["app"] != "echo" || we.Spec.Address != "10.1.2.3" {
		t.Errorf("workload entry = %v", &we.Spec)
	}
	if !slices.Equal(se.Spec.ExportTo, []string{"ns-client-a1b2"}) {
		t.Errorf("exportTo = %v", se.Spec.ExportTo)
	}
}

func TestMergeServiceEntryKeepsEveryExportNamespace(t *testing.T) {
	existing := ServiceEntry("echo", "ns", "ns-a", 8000)
	MergeServiceEntry(existing, ServiceEntry("echo", "ns", "ns-b", 8000))
	if !slices.Equal(existing.Spec.ExportTo, []string{"ns-a", "ns-b"}) {
		t.Errorf("exportTo = %v", existing.Spec.ExportTo)
	}
}

func TestPrincipalAndPolicy(t *testing.T) {
	p := Principal("cluster.local", "ns-client-a1b2", "curl")
	if p != "cluster.local/ns/ns-client-a1b2/sa/curl" {
		t.Errorf("principal = %q", p)
	}
	pol := AuthorizationPolicy("curl", "echo", "ns-server-a1b2", p)
	if pol.Name != "allow-curl-to-echo" || pol.Namespace != "ns-server-a1b2" ||
		pol.Spec.Selector.MatchLabels["app"] != "echo" ||
		pol.Spec.Rules[0].From[0].Source.Principals[0] != p {
		t.Errorf("policy = %+v", pol)
	}
}

func TestGatewayResourceName(t *testing.T) {
	a := GatewayResourceName("echo", "echo.example.com")
	if !strings.HasPrefix(a, "echo-gateway-echo-example-com-") ||
		len(a) != len("echo-gateway-echo-example-com-")+8 {
		t.Errorf("name = %q, want readable prefix plus 8-char hash", a)
	}
	if msgs := validation.IsDNS1123Label(a); len(msgs) > 0 {
		t.Errorf("name %q is not a DNS-1123 label: %v", a, msgs)
	}

	// Different hosts that normalize to the same slug get distinct hashes.
	dot := GatewayResourceName("echo", "a.b.example.com")
	dash := GatewayResourceName("echo", "a-b.example.com")
	if dot == dash {
		t.Errorf("different hosts collided on %q", dot)
	}

	// Long hosts cut the prefix cleanly and stay distinct.
	longA := GatewayResourceName("echo", strings.Repeat("a", 50)+".1.example.com")
	longB := GatewayResourceName("echo", strings.Repeat("a", 50)+".2.example.com")
	if longA == longB {
		t.Errorf("long hosts collided on %q", longA)
	}
	for _, name := range []string{longA, longB} {
		if len(name) > 63 || strings.HasSuffix(name, "-") {
			t.Errorf(
				"long name = %q (len %d), want <= 63 chars with no trailing dash",
				name,
				len(name),
			)
		}
		if msgs := validation.IsDNS1123Label(name); len(msgs) > 0 {
			t.Errorf("long name %q is not a DNS-1123 label: %v", name, msgs)
		}
	}
}

func TestMergeAndRemoveExportTo(t *testing.T) {
	tests := []struct {
		current   string
		wantVal   string
		wantAdded []string
	}{
		{"", ".,istio-ingress", []string{".", "istio-ingress"}},
		{".", ".,istio-ingress", []string{"istio-ingress"}},
		{".,ns-other", ".,ns-other,istio-ingress", []string{"istio-ingress"}},
		{".,istio-ingress", ".,istio-ingress", nil},
		{"*", "*", nil},
		{".,*", ".,*", nil},
		{"ns-a, ns-b", "ns-a,ns-b,.,istio-ingress", []string{".", "istio-ingress"}},
	}
	for _, tc := range tests {
		got, added := MergeExportTo(tc.current, ".", "istio-ingress")
		if got != tc.wantVal || !slices.Equal(added, tc.wantAdded) {
			t.Errorf(
				"MergeExportTo(%q) = (%q, %v), want (%q, %v)",
				tc.current, got, added, tc.wantVal, tc.wantAdded,
			)
		}
	}

	got := RemoveExportTo(".,istio-ingress,ns-extra", ".", "istio-ingress")
	if got != "ns-extra" {
		t.Errorf("RemoveExportTo = %q, want ns-extra", got)
	}
	if got := RemoveExportTo(".,ns-other,istio-ingress", "istio-ingress"); got != ".,ns-other" {
		t.Errorf("RemoveExportTo = %q, want .,ns-other", got)
	}
}

func TestGatewayBuildersAndMerges(t *testing.T) {
	name := GatewayResourceName("echo", "echo.example.com")
	sel := map[string]string{"istio": "ingress"}
	gw := Gateway(name, "ns-server-a1b2", sel, "echo.example.com", "ci-7")
	sel["istio"] = "mutated"
	if gw.Name != name || gw.Namespace != "ns-server-a1b2" || gw.Labels[RunLabel] != "ci-7" {
		t.Errorf("gateway meta = %+v", gw.ObjectMeta)
	}
	wantGW := &networkingapi.Gateway{
		Selector: map[string]string{"istio": "ingress"},
		Servers: []*networkingapi.Server{{
			Port:  &networkingapi.Port{Number: 80, Name: "http", Protocol: "HTTP"},
			Hosts: []string{"./echo.example.com"},
		}},
	}
	if d := cmp.Diff(wantGW, &gw.Spec, protocmp.Transform()); d != "" {
		t.Errorf("Gateway spec mismatch (-want +got):\n%s", d)
	}
	noRun := Gateway(name, "ns", map[string]string{"istio": "ingress"}, "a.example.com", "")
	if len(noRun.Labels) != 0 {
		t.Errorf("empty runID set labels: %v", noRun.Labels)
	}
	noRun.Labels = map[string]string{"keep": "yes"}
	MergeGateway(noRun, gw)
	if noRun.Labels["keep"] != "yes" || noRun.Labels[RunLabel] != "ci-7" ||
		noRun.Spec.Servers[0].Hosts[0] != "./echo.example.com" {
		t.Errorf("MergeGateway did not merge labels and update spec: %+v", noRun)
	}

	vs := VirtualService(
		name,
		"ns-server-a1b2",
		"echo.example.com",
		"ns-server-a1b2/"+name,
		"echo.ns-server-a1b2.svc.cluster.local",
		8000,
		"ci-7",
	)
	if vs.Labels[RunLabel] != "ci-7" {
		t.Errorf("VirtualService labels = %v, want mesh.lab/run=ci-7", vs.Labels)
	}
	wantVS := &networkingapi.VirtualService{
		Hosts:    []string{"echo.example.com"},
		Gateways: []string{"ns-server-a1b2/" + name},
		ExportTo: []string{".", "istio-ingress"},
		Http: []*networkingapi.HTTPRoute{{
			Route: []*networkingapi.HTTPRouteDestination{{
				Destination: &networkingapi.Destination{
					Host: "echo.ns-server-a1b2.svc.cluster.local",
					Port: &networkingapi.PortSelector{Number: 8000},
				},
			}},
		}},
	}
	if d := cmp.Diff(wantVS, &vs.Spec, protocmp.Transform()); d != "" {
		t.Errorf("VirtualService spec mismatch (-want +got):\n%s", d)
	}
	vsTarget := VirtualService(name, "ns", "old.example.com", "g", "d", 80, "")
	vsTarget.Labels = map[string]string{"keep": "yes"}
	MergeVirtualService(vsTarget, vs)
	if vsTarget.Labels["keep"] != "yes" || vsTarget.Labels[RunLabel] != "ci-7" ||
		vsTarget.Spec.Hosts[0] != "echo.example.com" {
		t.Errorf("MergeVirtualService did not merge labels and update spec: %+v", vsTarget)
	}

	podSel := map[string]string{"app": "echo"}
	pol, err := GatewayPolicy(
		name,
		"ns-server-a1b2",
		podSel,
		"cluster.local/ns/istio-ingress/sa/istio-ingress",
		"ci-7",
	)
	if err != nil {
		t.Fatalf("GatewayPolicy: %v", err)
	}
	podSel["app"] = "mutated"
	if pol.Labels[RunLabel] != "ci-7" {
		t.Errorf("GatewayPolicy labels = %v", pol.Labels)
	}
	wantPol := &securityapi.AuthorizationPolicy{
		Selector: &typev1beta1.WorkloadSelector{MatchLabels: map[string]string{"app": "echo"}},
		Action:   securityapi.AuthorizationPolicy_ALLOW,
		Rules: []*securityapi.Rule{{
			From: []*securityapi.Rule_From{{
				Source: &securityapi.Source{
					Principals: []string{"cluster.local/ns/istio-ingress/sa/istio-ingress"},
				},
			}},
		}},
	}
	if d := cmp.Diff(wantPol, &pol.Spec, protocmp.Transform()); d != "" {
		t.Errorf("GatewayPolicy spec mismatch (-want +got):\n%s", d)
	}
	polTarget, err := GatewayPolicy(name, "ns", map[string]string{"app": "echo"}, "old", "")
	if err != nil {
		t.Fatal(err)
	}
	polTarget.Labels = map[string]string{"keep": "yes"}
	MergePolicy(polTarget, pol)
	if polTarget.Labels["keep"] != "yes" || polTarget.Labels[RunLabel] != "ci-7" {
		t.Errorf("MergePolicy did not merge labels: %v", polTarget.Labels)
	}

	if _, err := GatewayPolicy(name, "ns", nil, "p", ""); err == nil {
		t.Error("GatewayPolicy with nil selector: want error")
	}
	if _, err := GatewayPolicy(name, "ns", map[string]string{}, "p", ""); err == nil {
		t.Error("GatewayPolicy with empty selector: want error")
	}
}
