package mesh

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery/cached/memory"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/restmapper"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

// staticTestMapper returns a static RESTMapper covering the kinds used in unit tests.
func staticTestMapper() meta.RESTMapper {
	m := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		{Group: "", Version: "v1"},
		{Group: "security.istio.io", Version: "v1"},
		{Group: "networking.istio.io", Version: "v1"},
		{Group: "rbac.authorization.k8s.io", Version: "v1"},
	})
	m.Add(
		schema.GroupVersionKind{Group: "", Version: "v1", Kind: "ConfigMap"},
		meta.RESTScopeNamespace,
	)
	m.Add(
		schema.GroupVersionKind{
			Group:   "security.istio.io",
			Version: "v1",
			Kind:    "AuthorizationPolicy",
		},
		meta.RESTScopeNamespace,
	)
	m.AddSpecific(
		schema.GroupVersionKind{Group: "networking.istio.io", Version: "v1", Kind: "Gateway"},
		schema.GroupVersionResource{
			Group:    "networking.istio.io",
			Version:  "v1",
			Resource: "gateways",
		},
		schema.GroupVersionResource{
			Group:    "networking.istio.io",
			Version:  "v1",
			Resource: "gateway",
		},
		meta.RESTScopeNamespace,
	)
	m.Add(
		schema.GroupVersionKind{
			Group:   "rbac.authorization.k8s.io",
			Version: "v1",
			Kind:    "ClusterRole",
		},
		meta.RESTScopeRoot,
	)
	return m
}

// shortcutTestMapper builds the real discovery + cache + shortcutExpander stack over FakeDiscovery.
func shortcutTestMapper() meta.RESTMapper {
	disc := &fakediscovery.FakeDiscovery{
		Fake: &k8stesting.Fake{
			Resources: []*metav1.APIResourceList{
				{
					GroupVersion: "v1",
					APIResources: []metav1.APIResource{
						{
							Name:         "configmaps",
							SingularName: "configmap",
							Namespaced:   true,
							Kind:         "ConfigMap",
							ShortNames:   []string{"cm"},
						},
					},
				},
				{
					GroupVersion: "security.istio.io/v1",
					APIResources: []metav1.APIResource{
						{
							Name:         "authorizationpolicies",
							SingularName: "authorizationpolicy",
							Namespaced:   true,
							Kind:         "AuthorizationPolicy",
							ShortNames:   []string{"ap"},
						},
					},
				},
			},
		},
	}
	cached := memory.NewMemCacheClient(disc)
	return restmapper.NewShortcutExpander(
		restmapper.NewDeferredDiscoveryRESTMapper(cached),
		cached,
		nil,
	)
}

// generateNameInterceptor mimics the API server filling generateName, uid, generation, and
// managedFields on Create.
func generateNameInterceptor() interceptor.Funcs {
	var seq atomic.Int32
	return interceptor.Funcs{
		Create: func(
			ctx context.Context,
			cl client.WithWatch,
			obj client.Object,
			opts ...client.CreateOption,
		) error {
			n := seq.Add(1)
			if obj.GetName() == "" && obj.GetGenerateName() != "" {
				obj.SetName(fmt.Sprintf("%sx7k%dp", obj.GetGenerateName(), n))
			}
			if obj.GetUID() == "" {
				obj.SetUID(types.UID(fmt.Sprintf("uid-%d", n)))
			}
			if obj.GetGeneration() == 0 {
				obj.SetGeneration(1)
			}
			if err := cl.Create(ctx, obj, opts...); err != nil {
				return err
			}
			obj.SetManagedFields([]metav1.ManagedFieldsEntry{{Manager: "bdd-test"}})
			return nil
		},
	}
}

func objectScenario(
	t *testing.T,
	mapper meta.RESTMapper,
	kubeCtx, runID string,
	logger *slog.Logger,
	objs ...client.Object,
) (*Scenario, client.Client) {
	t.Helper()
	s, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithInterceptorFuncs(generateNameInterceptor()).
		Build()
	var opts []ClusterOption
	if mapper != nil {
		opts = append(opts, WithRESTMapper("cluster-1", mapper))
	}
	cs, err := NewClusters("cluster-1", map[string]client.Client{"cluster-1": cl}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	cs.byKey["cluster-1"].context = kubeCtx
	sc := NewScenario(
		t.Context(),
		cs,
		Options{Scenario: scenario.Options{Timeout: time.Minute, Logger: logger}, RunID: runID},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	return sc, cl
}

func TestObjectSpecBuildersAndValidate(t *testing.T) {
	base := Object("configmap", "cfg").In("ns-server")
	changed := base.On("east").Match(`.data.host == "a"`)
	if base.Cluster() != "" || base.Expr() != "" {
		t.Errorf("builder changed base: %+v", base)
	}
	if changed.Resource() != "configmap" || changed.Name() != "cfg" ||
		changed.Namespace() != "ns-server" || changed.Cluster() != "east" ||
		changed.Expr() != `.data.host == "a"` {
		t.Errorf("builder lost fields: %+v", changed)
	}
	if err := changed.Validate(); err != nil {
		t.Errorf("Validate valid spec: %v", err)
	}
	if err := Object("", "").Validate(); err == nil {
		t.Error("Validate empty resource/name: want error")
	}
}

func TestCreateObjectReplacesNamespaceAndCleansUp(t *testing.T) {
	base, cl := objectScenario(t, staticTestMapper(), "kind-bdd-mesh-1", "run-42", nil)
	sc := NewScenario(t.Context(), base.Clusters(), Options{
		Scenario: scenario.Options{Timeout: time.Minute},
		RunID:    "run-42",
		Vars:     map[string]string{"host": "echo.example.com"},
	})
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	if err := CreateObject(sc, []byte(`
apiVersion: v1
kind: ConfigMap
metadata:
  name: cfg
  namespace: ns-server
data:
  host: echo.example.com
`)); err != nil {
		t.Fatalf("CreateObject: %v", err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatalf("Wait: %v", err)
	}

	var got corev1.ConfigMap
	key := client.ObjectKey{Namespace: sc.Namespace("ns-server"), Name: "cfg"}
	if err := cl.Get(t.Context(), key, &got); err != nil {
		t.Fatalf("Get created ConfigMap: %v", err)
	}
	if got.Labels["mesh.lab/scenario"] != sc.Suffix() || got.Labels["mesh.lab/run"] != "run-42" {
		t.Errorf(
			"labels = %v, want mesh.lab/scenario=%s and mesh.lab/run=run-42",
			got.Labels, sc.Suffix(),
		)
	}

	// A config variable and the built-in $suffix are jq variables.
	if err := CheckObject(
		t.Context(), sc,
		Object("configmap", "cfg").In("ns-server").
			Match(`.data.host == $host and .metadata.labels["mesh.lab/scenario"] == $suffix`),
		scenario.Every(time.Millisecond), scenario.Within(time.Second),
	); err != nil {
		t.Fatalf("CheckObject: %v", err)
	}

	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatalf("Teardown: %v", err)
	}
	if err := cl.Get(t.Context(), key, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("after Teardown: want NotFound, got %v", err)
	}
	var cleanups []string
	for _, l := range sc.Report().Lines {
		if l.Kind == "cleanup" {
			cleanups = append(cleanups, l.Name)
		}
	}
	want := "delete object ConfigMap ns-server/cfg (cluster-1)"
	if !slices.Contains(cleanups, want) {
		t.Errorf("cleanups = %v, want %s", cleanups, want)
	}
}

func TestValidateObjectCompilesWithScenarioVars(t *testing.T) {
	sc, _ := objectScenario(t, staticTestMapper(), "", "", nil)
	ok := Object("cm", "x").In("ns").Match(`.metadata.namespace | endswith($suffix)`)
	if err := ValidateObject(sc, ok); err != nil {
		t.Errorf("ValidateObject: %v", err)
	}
	bad := Object("cm", "x").In("ns").Match(`.data.x == $nope`)
	if err := ValidateObject(sc, bad); err == nil || !strings.Contains(err.Error(), "$nope") {
		t.Errorf("err = %v, want the unknown variable named", err)
	}
	nsForm := Object("cm", "x").In("ns").Match(`.metadata.namespace == "${namespace:ns}"`)
	if err := ValidateObject(sc, nsForm); err != nil {
		t.Errorf("ValidateObject with ${namespace:ns}: %v", err)
	}
	realNS := Object("cm", "x").In(sc.Namespace("ns")).Match(`true`)
	if err := ValidateObject(sc, realNS); err == nil ||
		!strings.Contains(err.Error(), "is a real name") {
		t.Errorf("err = %v, want a real namespace name refused", err)
	}
}

func TestCreateObjectClusterAnnotationAndClusterScoped(t *testing.T) {
	s, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	west := fake.NewClientBuilder().
		WithScheme(s).
		WithInterceptorFuncs(generateNameInterceptor()).
		Build()
	east := fake.NewClientBuilder().
		WithScheme(s).
		WithInterceptorFuncs(generateNameInterceptor()).
		Build()
	m := staticTestMapper()
	cs, err := NewClusters(
		"west",
		map[string]client.Client{"west": west, "east": east},
		WithRESTMapper("west", m),
		WithRESTMapper("east", m),
	)
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScenario(t.Context(), cs, Options{Scenario: scenario.Options{Timeout: time.Minute}})
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })

	// Target east via annotation; annotation must be removed before Create.
	if err := CreateObject(sc, []byte(`
apiVersion: v1
kind: ConfigMap
metadata:
  name: on-east
  namespace: ns-app
  annotations:
    mesh.lab/cluster: east
data: {k: v}
`)); err != nil {
		t.Fatalf("CreateObject on east: %v", err)
	}
	// Cluster-scoped ClusterRole: no namespace, no EnsureNamespace.
	if err := CreateObject(sc, []byte(`
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: bdd-reader
rules: []
`)); err != nil {
		t.Fatalf("CreateObject cluster-scoped: %v", err)
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatalf("Wait: %v", err)
	}

	eastKey := client.ObjectKey{Namespace: sc.Namespace("ns-app"), Name: "on-east"}
	var eastCM corev1.ConfigMap
	if err := east.Get(t.Context(), eastKey, &eastCM); err != nil {
		t.Fatalf("east ConfigMap missing: %v", err)
	}
	if _, ok := eastCM.Annotations["mesh.lab/cluster"]; ok {
		t.Errorf("cluster annotation was not stripped: %v", eastCM.Annotations)
	}
	if err := west.Get(t.Context(), eastKey, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("west should not have east ConfigMap, got %v", err)
	}

	var role rbacv1.ClusterRole
	if err := west.Get(t.Context(), client.ObjectKey{Name: "bdd-reader"}, &role); err != nil {
		t.Fatalf("ClusterRole missing: %v", err)
	}
	// Cluster-scoped check uses no -n and passes.
	if err := CheckObject(
		t.Context(), sc,
		Object("clusterrole", "bdd-reader").Match(`.metadata.name == "bdd-reader"`),
		scenario.Every(time.Millisecond), scenario.Within(time.Second),
	); err != nil {
		t.Fatalf("CheckObject cluster-scoped: %v", err)
	}

	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatalf("Teardown: %v", err)
	}
	if err := east.Get(t.Context(), eastKey, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("east ConfigMap not deleted on Teardown: %v", err)
	}
	roleKey := client.ObjectKey{Name: "bdd-reader"}
	if err := west.Get(t.Context(), roleKey, &rbacv1.ClusterRole{}); !apierrors.IsNotFound(err) {
		t.Errorf("ClusterRole not deleted on Teardown: %v", err)
	}
}

func TestCreateObjectValidationAndDuplicate(t *testing.T) {
	sc, _ := objectScenario(t, staticTestMapper(), "", "", nil)
	validYAML := []byte(
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm1\n  namespace: ns\n",
	)

	cm := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: x\n  namespace: ns\n"
	for name, yamlDoc := range map[string]string{
		"generateName":          "apiVersion: v1\nkind: ConfigMap\nmetadata: {generateName: x-, namespace: ns}\n",
		"empty YAML":            "",
		"two objects":           string(validYAML) + "---\n" + string(validYAML),
		"no apiVersion":         "kind: ConfigMap\nmetadata: {name: x, namespace: ns}\n",
		"leading slash apiVer":  "apiVersion: /v1\nkind: ConfigMap\nmetadata: {name: x, namespace: ns}\n",
		"trailing slash apiVer": "apiVersion: apps/\nkind: ConfigMap\nmetadata: {name: x, namespace: ns}\n",
		"bare slash apiVer":     "apiVersion: /\nkind: ConfigMap\nmetadata: {name: x, namespace: ns}\n",
		"no kind":               "apiVersion: v1\nmetadata: {name: x, namespace: ns}\n",
		"no name":               "apiVersion: v1\nkind: ConfigMap\nmetadata: {namespace: ns}\n",
		"non-string label":      cm + "  labels:\n    tier: 1\n",
		"non-string annotation": cm + "  annotations:\n    count: 1\n",
		"unknown cluster":       cm + "  annotations:\n    mesh.lab/cluster: nope\n",
		"namespace kind":        "apiVersion: v1\nkind: Namespace\nmetadata: {name: x}\n",
		"real namespace":        "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x, namespace: " + sc.Namespace("ns") + "}\n",
	} {
		t.Run(name, func(t *testing.T) {
			if err := CreateObject(sc, []byte(yamlDoc)); err == nil {
				t.Fatalf("CreateObject(%q) succeeded, want error", name)
			}
		})
	}

	// The same object twice fails at once.
	if err := CreateObject(sc, validYAML); err != nil {
		t.Fatalf("first CreateObject: %v", err)
	}
	if err := CreateObject(sc, validYAML); err == nil ||
		!strings.Contains(err.Error(), "already started") {
		t.Fatalf("duplicate object err = %v, want already started", err)
	}
}

func TestCheckObjectMatchAndEdgeCases(t *testing.T) {
	sc, cl := objectScenario(t, staticTestMapper(), "kind-bdd-mesh-1", "", nil)
	ns := sc.Namespace("ns-server")
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cfg-1", Namespace: ns, Generation: 1},
		Data:       map[string]string{"host": "echo.example.com", "note": "$literal"},
	}
	if err := cl.Create(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	gw := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "networking.istio.io/v1",
			"kind":       "Gateway",
			"metadata":   map[string]any{"name": "gw-1", "namespace": ns},
			"spec":       map[string]any{"selector": map[string]any{"istio": "ingress"}},
		},
	}
	if err := cl.Create(t.Context(), gw); err != nil {
		t.Fatal(err)
	}

	poll := []scenario.PollOption{scenario.Every(time.Millisecond), scenario.Within(time.Second)}
	fastFail := []scenario.PollOption{
		scenario.Every(time.Hour),
		scenario.Within(20 * time.Millisecond),
	}

	t.Run("namespace form expands in jq", func(t *testing.T) {
		if err := CheckObject(
			t.Context(), sc,
			Object("configmap", "cfg-1").In("ns-server").
				Match(`.metadata.namespace == "${namespace:ns-server}"`),
			poll...,
		); err != nil {
			t.Fatalf("CheckObject ${namespace:ns-server}: %v", err)
		}
	})

	t.Run("number field passes", func(t *testing.T) {
		if err := CheckObject(
			t.Context(), sc,
			Object("configmap", "cfg-1").In("ns-server").Match(`.metadata.generation == 1`),
			poll...,
		); err != nil {
			t.Fatalf("CheckObject number: %v", err)
		}
	})

	t.Run("jq string literal with dollar passes", func(t *testing.T) {
		if err := CheckObject(
			t.Context(), sc,
			Object("configmap", "cfg-1").In("ns-server").Match(`.data.note == "$literal"`),
			poll...,
		); err != nil {
			t.Fatalf("CheckObject dollar literal: %v", err)
		}
	})

	t.Run("local as variable passes", func(t *testing.T) {
		if err := CheckObject(
			t.Context(), sc,
			Object("configmap", "cfg-1").
				In("ns-server").
				Match(`.data.host as $x | $x == "echo.example.com"`),
			poll...,
		); err != nil {
			t.Fatalf("CheckObject local var: %v", err)
		}
	})

	t.Run("group-qualified resource passes", func(t *testing.T) {
		if err := CheckObject(
			t.Context(), sc,
			Object("gateway.networking.istio.io", "gw-1").
				In("ns-server").
				Match(`.spec.selector.istio == "ingress"`),
			poll...,
		); err != nil {
			t.Fatalf("CheckObject gateway.networking.istio.io: %v", err)
		}
	})

	t.Run("two-output expression fails", func(t *testing.T) {
		err := CheckObject(
			t.Context(), sc,
			Object("configmap", "cfg-1").In("ns-server").Match(`true, false`),
			fastFail...,
		)
		if err == nil || !strings.Contains(err.Error(), "multiple values") {
			t.Fatalf("err = %v, want multiple values failure", err)
		}
	})

	t.Run("many outputs end with ellipsis", func(t *testing.T) {
		err := CheckObject(
			t.Context(), sc,
			Object("configmap", "cfg-1").In("ns-server").Match(`1, 2, 3, 4, 5, 6`),
			fastFail...,
		)
		if err == nil || !strings.Contains(err.Error(), "1, 2, 3, 4, 5, ...") {
			t.Fatalf("err = %v, want ellipsis after 5 values", err)
		}
	})

	t.Run("false result includes result and kubectl hint", func(t *testing.T) {
		err := CheckObject(
			t.Context(), sc,
			Object("configmap", "cfg-1").In("ns-server").Match(`.data.host == "wrong"`),
			fastFail...,
		)
		want := `kubectl --context kind-bdd-mesh-1 -n ` + ns +
			` get configmap cfg-1 -o json | jq -- '.data.host == "wrong"'`
		if err == nil || !strings.Contains(err.Error(), "jq returned false") ||
			!strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v, want false and hint %q", err, want)
		}
	})
}

func TestCreateObjectFixedNameRegistersCleanupBeforeCreate(t *testing.T) {
	s, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(
				ctx context.Context,
				c client.WithWatch,
				obj client.Object,
				opts ...client.CreateOption,
			) error {
				if err := c.Create(ctx, obj, opts...); err != nil {
					return err
				}
				// Simulate a lost response after the server stored the ConfigMap.
				if obj.GetObjectKind().GroupVersionKind().Kind == "ConfigMap" {
					return errors.New("connection reset after write")
				}
				return nil
			},
		}).
		Build()
	cs, err := NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		WithRESTMapper("cluster-1", staticTestMapper()),
	)
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScenario(t.Context(), cs, Options{Scenario: scenario.Options{Timeout: time.Minute}})
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })

	err = CreateObject(sc, []byte(`
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm-fixed
  namespace: ns-server
`))
	if err != nil {
		t.Fatalf("CreateObject: %v", err)
	}
	if err := sc.Wait(t.Context()); err == nil {
		t.Fatal("Wait succeeded, want simulated create error")
	}
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatalf("Teardown: %v", err)
	}
	key := client.ObjectKey{Namespace: sc.Namespace("ns-server"), Name: "cm-fixed"}
	if err := cl.Get(t.Context(), key, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("after Teardown: want NotFound, got %v", err)
	}
}

func TestCheckObjectSeesManagedFields(t *testing.T) {
	s, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(
				ctx context.Context,
				c client.WithWatch,
				key client.ObjectKey,
				obj client.Object,
				opts ...client.GetOption,
			) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				obj.SetManagedFields([]metav1.ManagedFieldsEntry{{Manager: "controller"}})
				return nil
			},
		}).
		Build()
	cs, err := NewClusters(
		"cluster-1",
		map[string]client.Client{"cluster-1": cl},
		WithRESTMapper("cluster-1", staticTestMapper()),
	)
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScenario(t.Context(), cs, Options{Scenario: scenario.Options{Timeout: time.Minute}})
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	ns := sc.Namespace("ns-server")
	if err := cl.Create(t.Context(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cfg-mf", Namespace: ns},
	}); err != nil {
		t.Fatal(err)
	}
	if err := CheckObject(
		t.Context(), sc,
		Object("configmap", "cfg-mf").
			In("ns-server").
			Match(`.metadata.managedFields[0].manager == "controller"`),
		scenario.Every(time.Millisecond), scenario.Within(time.Second),
	); err != nil {
		t.Fatalf("CheckObject managedFields: %v", err)
	}
}

func TestCheckObjectShortNamesThroughShortcutExpander(t *testing.T) {
	sc, cl := objectScenario(t, shortcutTestMapper(), "", "", nil)
	ns := sc.Namespace("ns-server")
	if err := cl.Create(t.Context(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cfg-short", Namespace: ns},
		Data:       map[string]string{"host": "echo"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := CheckObject(
		t.Context(), sc,
		Object("cm", "cfg-short").In("ns-server").Match(`.data.host == "echo"`),
		scenario.Every(time.Millisecond), scenario.Within(time.Second),
	); err != nil {
		t.Fatalf("CheckObject short name cm: %v", err)
	}
	if err := CheckObjectGone(
		t.Context(), sc,
		Object("ap", "missing-policy").In("ns-server"),
		scenario.Every(time.Millisecond), scenario.Within(time.Second),
	); err != nil {
		t.Fatalf("CheckObjectGone short name ap: %v", err)
	}
}

func TestCheckObjectGone(t *testing.T) {
	sc, cl := objectScenario(t, staticTestMapper(), "kind-bdd-mesh-1", "", nil)
	ns := sc.Namespace("ns-server")
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "still-here", Namespace: ns}}
	if err := cl.Create(t.Context(), cm); err != nil {
		t.Fatal(err)
	}

	// Fails while the object exists, with a gone hint (no jq).
	err := CheckObjectGone(
		t.Context(), sc,
		Object("configmap", "still-here").In("ns-server"),
		scenario.Every(time.Hour), scenario.Within(20*time.Millisecond),
	)
	wantHint := `kubectl --context kind-bdd-mesh-1 -n ` + ns + ` get configmap still-here`
	if err == nil || !strings.Contains(err.Error(), "object still exists") ||
		!strings.Contains(err.Error(), wantHint) || strings.Contains(err.Error(), "| jq") {
		t.Fatalf("gone while exists err = %v, want hint %q with no jq", err, wantHint)
	}

	// Passes once deleted.
	if err := cl.Delete(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	if err := CheckObjectGone(
		t.Context(), sc,
		Object("configmap", "still-here").In("ns-server"),
		scenario.Every(time.Millisecond), scenario.Within(time.Second),
	); err != nil {
		t.Fatalf("CheckObjectGone after delete: %v", err)
	}
}

type countingResetMapper struct {
	meta.RESTMapper
	resets int
}

func (m *countingResetMapper) Reset() { m.resets++ }

type failingKindForMapper struct {
	meta.RESTMapper
	err   error
	calls int
}

func (m *failingKindForMapper) KindFor(
	r schema.GroupVersionResource,
) (schema.GroupVersionKind, error) {
	m.calls++
	return schema.GroupVersionKind{}, m.err
}

func TestCheckObjectNonRetryableErrorsStopPolling(t *testing.T) {
	rm := &countingResetMapper{RESTMapper: staticTestMapper()}
	// Wrap a non-resettable outer mapper with newResettableMapper, matching LoadClusters.
	wrapped := newResettableMapper(staticTestMapper(), rm)
	sc, cl := objectScenario(t, wrapped, "", "", nil)
	ns := sc.Namespace("ns-server")
	if err := cl.Create(t.Context(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cfg-1", Namespace: ns},
		Data:       map[string]string{"host": "echo"},
	}); err != nil {
		t.Fatal(err)
	}

	// Long Within: if StopPolling were missing, these would time out after 5s instead of 1 try.
	longPoll := []scenario.PollOption{
		scenario.Every(10 * time.Millisecond),
		scenario.Within(5 * time.Second),
	}

	t.Run("no-match after reset stops polling through wrapper", func(t *testing.T) {
		err := CheckObject(
			t.Context(), sc,
			Object("no-such-kind", "x").In("ns-server").Match("true"),
			longPoll...,
		)
		if err == nil {
			t.Fatal("want error for unknown resource")
		}
		if rm.resets != 1 {
			t.Errorf("mapper resets = %d, want 1", rm.resets)
		}
	})

	t.Run("ambiguous resource stops polling with group hint", func(t *testing.T) {
		ambig := meta.NewDefaultRESTMapper([]schema.GroupVersion{
			{Group: "networking.istio.io", Version: "v1"},
			{Group: "gateway.networking.k8s.io", Version: "v1"},
		})
		for _, group := range []string{"networking.istio.io", "gateway.networking.k8s.io"} {
			ambig.AddSpecific(
				schema.GroupVersionKind{Group: group, Version: "v1", Kind: "Gateway"},
				schema.GroupVersionResource{Group: group, Version: "v1", Resource: "gateways"},
				schema.GroupVersionResource{Group: group, Version: "v1", Resource: "gateway"},
				meta.RESTScopeNamespace,
			)
		}
		ambigSc, _ := objectScenario(t, ambig, "", "", nil)
		err := CheckObject(
			t.Context(), ambigSc,
			Object("gateway", "gw-1").In("ns-server").Match("true"),
			longPoll...,
		)
		if err == nil || !strings.Contains(err.Error(), "<resource>.<group>") {
			t.Fatalf("err = %v, want <resource>.<group> guidance", err)
		}
		lines := ambigSc.Report().Lines
		if last := lines[len(lines)-1]; last.Tries != 1 {
			t.Errorf("tries = %d, want 1 (StopPolling)", last.Tries)
		}
	})

	t.Run("resolveMappingOnce preserves non-no-match error on full GVR", func(t *testing.T) {
		wantErr := errors.New("discovery down")
		fm := &failingKindForMapper{RESTMapper: staticTestMapper(), err: wantErr}
		_, err := resolveMappingOnce(t.Context(), fm, "gateway.networking.istio.io")
		if !errors.Is(err, wantErr) || fm.calls != 1 {
			t.Fatalf("err = %v, calls = %d; want %v with 1 call", err, fm.calls, wantErr)
		}
	})

	// A controller can still fill in the field, so a jq runtime error is retried.
	t.Run("jq runtime type error is retried", func(t *testing.T) {
		err := CheckObject(
			t.Context(), sc,
			Object("configmap", "cfg-1").In("ns-server").Match(`.data.host + 1`),
			scenario.Every(10*time.Millisecond), scenario.Within(100*time.Millisecond),
		)
		if err == nil || !strings.Contains(err.Error(), "jq error") {
			t.Fatalf("err = %v, want jq error", err)
		}
		lines := sc.Report().Lines
		if last := lines[len(lines)-1]; last.Tries < 2 {
			t.Errorf("tries = %d, want more than 1 (retried)", last.Tries)
		}
	})

	t.Run("cluster without mapper fails cleanly", func(t *testing.T) {
		noMapperSc, _ := objectScenario(t, nil, "", "", nil)
		if err := CheckObject(
			t.Context(), noMapperSc,
			Object("configmap", "cfg-1").In("ns-server").Match("true"),
			longPoll...,
		); err == nil || !strings.Contains(err.Error(), "no REST mapper") {
			t.Fatalf("err = %v, want no REST mapper error", err)
		}
	})

	t.Run("nil scenario returns error", func(t *testing.T) {
		yamlDoc := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x}\n")
		if err := CreateObject(nil, yamlDoc); err == nil {
			t.Error("CreateObject(nil): want error")
		}
		if err := CheckObject(t.Context(), nil, Object("cm", "x").In("ns").Match("true")); err == nil {
			t.Error("CheckObject(nil): want error")
		}
		if err := CheckObjectGone(t.Context(), nil, Object("cm", "x").In("ns")); err == nil {
			t.Error("CheckObjectGone(nil): want error")
		}
	})
}

func TestKubectlHintQuotingAndFlags(t *testing.T) {
	vars := map[string]string{"note": "don't -x", "suffix": "1a2b3c4d", "unused": "u"}
	got := kubectlHint(
		"kind-bdd-mesh-1", "ns-server-1a2b3c4d", " configmap ", "cfg-1",
		`.data.msg == "it's ok" and .data.note == $note and .x == $suffix`,
		vars,
	)
	want := `kubectl --context kind-bdd-mesh-1 -n ns-server-1a2b3c4d get configmap cfg-1 ` +
		`-o json | jq --arg note 'don'\''t -x' --arg suffix '1a2b3c4d' ` +
		`-- '.data.msg == "it'\''s ok" and .data.note == $note and .x == $suffix'`
	if got != want {
		t.Errorf("hint =\n%s\nwant:\n%s", got, want)
	}

	clusterScoped := kubectlHint("", "", "clusterrole", "reader", `.metadata.name == "reader"`, nil)
	if strings.Contains(clusterScoped, "--context") || strings.Contains(clusterScoped, " -n ") {
		t.Errorf("cluster-scoped hint should omit --context and -n: %s", clusterScoped)
	}

	if gone := kubectlHint("", "ns-1", "configmap", "cfg-1", "", nil); gone != "kubectl -n ns-1 get configmap cfg-1" {
		t.Errorf("gone hint = %q", gone)
	}
}

func TestCheckObjectDebugLogging(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sc, cl := objectScenario(t, staticTestMapper(), "kind-bdd-mesh-1", "", logger)
	ns := sc.Namespace("ns-server")
	if err := cl.Create(t.Context(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cfg-1", Namespace: ns},
		Data:       map[string]string{"host": "echo"},
	}); err != nil {
		t.Fatal(err)
	}
	_ = CheckObject(
		t.Context(), sc,
		Object("configmap", "cfg-1").In("ns-server").Match(`.data.host == "other"`),
		scenario.Every(time.Hour), scenario.Within(20*time.Millisecond),
	)

	log := buf.String()
	for _, want := range []string{
		`msg="poll try"`, "resource=configmap", "namespace=" + ns, "name=cfg-1", "got=false",
		`level=ERROR msg="check failed"`, "kubectl --context kind-bdd-mesh-1",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, `msg="task failed"`) {
		t.Errorf("log has task failed:\n%s", log)
	}
	for line := range strings.SplitSeq(strings.TrimSpace(log), "\n") {
		if strings.Contains(line, `msg="poll try"`) && strings.Contains(line, "kubectl") {
			t.Errorf("poll try line should stay short without kubectl hint: %s", line)
		}
	}
}

// An object that already existed is not ours: a refused create must not delete it.
func TestCreateObjectKeepsAnObjectThatExistedBefore(t *testing.T) {
	sc, cl := objectScenario(t, staticTestMapper(), "", "", nil)
	ns := sc.Namespace("ns-server")
	if err := cl.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Create(t.Context(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "taken", Namespace: ns},
	}); err != nil {
		t.Fatal(err)
	}
	yamlDoc := []byte(
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: taken, namespace: ns-server}\n",
	)
	if err := CreateObject(sc, yamlDoc); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err == nil {
		t.Fatal("Wait: want the AlreadyExists error")
	}
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "taken"}, &corev1.ConfigMap{}); err != nil {
		t.Fatalf("the object that existed before was deleted: %v", err)
	}
}

func TestCreateObjectAcceptsNullLabels(t *testing.T) {
	sc, _ := objectScenario(t, staticTestMapper(), "", "", nil)
	doc := []byte(
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x, namespace: ns-server, labels: null}\n",
	)
	if err := CreateObject(sc, doc); err != nil {
		t.Fatalf("labels: null: %v", err)
	}
}

func TestCreateObjectMergesScenarioAndRunLabels(t *testing.T) {
	t.Run("without run ID keeps existing labels and sets scenario label", func(t *testing.T) {
		sc, cl := objectScenario(t, staticTestMapper(), "", "", nil)
		err := CreateObject(sc, []byte(`
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: bdd-keep-labels
  labels:
    team: qa
    tier: smoke
rules: []
`))
		if err != nil {
			t.Fatalf("CreateObject: %v", err)
		}
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		var role rbacv1.ClusterRole
		if err := cl.Get(t.Context(), client.ObjectKey{Name: "bdd-keep-labels"}, &role); err != nil {
			t.Fatalf("Get ClusterRole: %v", err)
		}
		if role.Labels["team"] != "qa" || role.Labels["tier"] != "smoke" {
			t.Errorf("existing labels lost: %v", role.Labels)
		}
		if role.Labels["mesh.lab/scenario"] != sc.Suffix() {
			t.Errorf(
				"mesh.lab/scenario = %q, want %q",
				role.Labels["mesh.lab/scenario"],
				sc.Suffix(),
			)
		}
		if _, hasRun := role.Labels["mesh.lab/run"]; hasRun {
			t.Errorf("unexpected mesh.lab/run when RunID is empty: %v", role.Labels)
		}
	})

	t.Run("with run ID keeps existing labels and sets scenario and run labels", func(t *testing.T) {
		sc, cl := objectScenario(t, staticTestMapper(), "", "ci-77", nil)
		err := CreateObject(sc, []byte(`
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm-keep-labels
  namespace: ns-server
  labels:
    team: qa
data:
  k: v
`))
		if err != nil {
			t.Fatalf("CreateObject: %v", err)
		}
		if err := sc.Wait(t.Context()); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		var cm corev1.ConfigMap
		key := client.ObjectKey{Namespace: sc.Namespace("ns-server"), Name: "cm-keep-labels"}
		if err := cl.Get(t.Context(), key, &cm); err != nil {
			t.Fatalf("Get ConfigMap: %v", err)
		}
		if cm.Labels["team"] != "qa" {
			t.Errorf("existing label lost: %v", cm.Labels)
		}
		if cm.Labels["mesh.lab/scenario"] != sc.Suffix() {
			t.Errorf("mesh.lab/scenario = %q, want %q", cm.Labels["mesh.lab/scenario"], sc.Suffix())
		}
		if cm.Labels["mesh.lab/run"] != "ci-77" {
			t.Errorf("mesh.lab/run = %q, want ci-77", cm.Labels["mesh.lab/run"])
		}
	})
}
