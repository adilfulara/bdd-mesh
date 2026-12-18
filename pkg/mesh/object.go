package mesh

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"strings"
	"sync/atomic"

	"github.com/itchyny/gojq"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubeyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/objects"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

const (
	clusterAnnotation = "mesh.lab/cluster"

	// maxMultiValues caps how many outputs a multi-value jq error prints.
	maxMultiValues = 5
)

// ObjectSpec describes one Kubernetes object to check. It is a value type and never touches the
// cluster until passed to CheckObject or CheckObjectGone.
type ObjectSpec struct {
	resource string
	name     string
	ns       string // logical namespace; the scenario adds its suffix
	cluster  string // empty means the default cluster
	expr     string // jq expression for CheckObject
}

// Object starts a spec for checking the named Kubernetes object.
func Object(resource, name string) ObjectSpec {
	return ObjectSpec{resource: resource, name: name}
}

// In sets the logical namespace. The scenario adds its unique suffix at run time.
func (o ObjectSpec) In(ns string) ObjectSpec {
	o.ns = ns
	return o
}

// On sets the cluster. Without it the check runs on the default cluster.
func (o ObjectSpec) On(cluster string) ObjectSpec {
	o.cluster = cluster
	return o
}

// Match sets the jq expression that CheckObject evaluates against the object JSON. Every
// scenario variable is a jq variable, for example $suffix.
func (o ObjectSpec) Match(expr string) ObjectSpec {
	o.expr = expr
	return o
}

// Resource returns the Kubernetes resource name (singular, plural, short name, or with group).
func (o ObjectSpec) Resource() string { return o.resource }

// Name returns the object name.
func (o ObjectSpec) Name() string { return o.name }

// Namespace returns the logical namespace set with In, or "" for cluster-scoped.
func (o ObjectSpec) Namespace() string { return o.ns }

// Cluster returns the cluster set with On, or "" for the default cluster.
func (o ObjectSpec) Cluster() string { return o.cluster }

// Expr returns the jq expression set with Match.
func (o ObjectSpec) Expr() string { return o.expr }

// Validate reports every problem with the spec at once.
func (o ObjectSpec) Validate() error {
	var errs []error
	if strings.TrimSpace(o.resource) == "" {
		errs = append(errs, errors.New("resource is required"))
	}
	if strings.TrimSpace(o.name) == "" {
		errs = append(errs, errors.New("name is required"))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("mesh: object %s %s: %w", o.resource, o.name, err)
	}
	return nil
}

func (o ObjectSpec) describe(realNS string) string {
	if realNS == "" {
		return fmt.Sprintf("check %s %s", o.resource, o.name)
	}
	return fmt.Sprintf("check %s %s/%s", o.resource, realNS, o.name)
}

func (o ObjectSpec) checkName(realNS, verb string) string {
	return o.describe(realNS) + " " + verb
}

// logTry logs one poll try at DEBUG with short fields: resource, optional namespace, name, and
// either the jq/existence result or the error.
func (o ObjectSpec) logTry(
	ctx context.Context,
	sc *Scenario,
	taskName string,
	try int,
	realNS, status, got string,
	runErr error,
) {
	if !sc.Logger().Enabled(ctx, slog.LevelDebug) {
		return
	}
	attrs := []slog.Attr{
		slog.String("task", taskName),
		slog.Int("try", try),
		slog.String("status", status),
		slog.String("resource", o.resource),
	}
	if realNS != "" {
		attrs = append(attrs, slog.String("namespace", realNS))
	}
	attrs = append(attrs, slog.String("name", o.name))
	if runErr != nil {
		attrs = append(attrs, slog.Any("err", runErr))
	} else {
		attrs = append(attrs, slog.String("got", got))
	}
	sc.Logger().LogAttrs(ctx, slog.LevelDebug, "poll try", attrs...)
}

// objectTarget holds the resolved cluster client, mapper, and real namespace for a check.
type objectTarget struct {
	cluster string
	ns      string
	client  client.Client
	mapper  meta.RESTMapper
}

func resolveObjectTarget(sc *Scenario, o ObjectSpec) (objectTarget, error) {
	if sc == nil {
		return objectTarget{}, errors.New("mesh: scenario is nil")
	}
	if sc.clusters == nil {
		return objectTarget{}, errors.New("mesh: scenario has no clusters")
	}
	clusterName := o.cluster
	if clusterName == "" {
		clusterName = sc.clusters.Default()
	}
	cl, err := sc.clusters.Get(clusterName)
	if err != nil {
		return objectTarget{}, err
	}
	mapper, err := sc.clusters.mapper(clusterName)
	if err != nil {
		return objectTarget{}, err
	}
	realNS := ""
	if o.ns != "" {
		if err := sc.checkLogical(o.ns); err != nil {
			return objectTarget{}, err
		}
		realNS = sc.Namespace(o.ns)
	}
	return objectTarget{cluster: clusterName, ns: realNS, client: cl, mapper: mapper}, nil
}

// CreateObject parses one Kubernetes object from yamlBytes and starts background work under
// "object <Kind>[.<group>] [<ns>/]<name> (<cluster>)" that ensures its namespace (when
// namespaced), registers its deletion cleanup and creates it. Expand variables in yamlBytes
// before the call. metadata.generateName is not supported: the scenario namespace already
// keeps fixed names apart, and ${suffix} keeps cluster-scoped names apart.
func CreateObject(sc *Scenario, yamlBytes []byte) error {
	if sc == nil {
		return errors.New("mesh: scenario is nil")
	}
	obj, err := parseSingleObjectYAML(yamlBytes)
	if err != nil {
		return fmt.Errorf("mesh: object: %w", err)
	}
	if err := validateCreatedObject(obj); err != nil {
		return fmt.Errorf("mesh: object: %w", err)
	}
	gvk := obj.GroupVersionKind()

	anns, hasAnns, err := stringMapField(obj, "annotations")
	if err != nil {
		return fmt.Errorf("mesh: object %s: metadata.annotations: %w", obj.GetName(), err)
	}
	labels, _, err := stringMapField(obj, "labels")
	if err != nil {
		return fmt.Errorf("mesh: object %s: metadata.labels: %w", obj.GetName(), err)
	}

	clusterName := ""
	if hasAnns {
		if v, ok := anns[clusterAnnotation]; ok {
			clusterName = strings.TrimSpace(v)
			delete(anns, clusterAnnotation)
			if len(anns) == 0 {
				obj.SetAnnotations(nil)
			} else {
				obj.SetAnnotations(anns)
			}
		}
	}
	if sc.clusters == nil {
		return errors.New("mesh: scenario has no clusters")
	}
	if clusterName == "" {
		clusterName = sc.clusters.Default()
	}
	cl, err := sc.clusters.Get(clusterName)
	if err != nil {
		return err
	}
	mapper, err := sc.clusters.mapper(clusterName)
	if err != nil {
		return err
	}

	workName := objectWorkName(gvk, obj.GetNamespace(), obj.GetName(), clusterName)
	logicalNS := obj.GetNamespace()
	if logicalNS != "" {
		// Objects never set a revision: a first use fixes "no revision".
		if err := sc.claimRevision(clusterName, logicalNS, ""); err != nil {
			return fmt.Errorf("mesh: %s: %w", workName, err)
		}
	}

	return sc.Go(workName, func(ctx context.Context) error {
		mapping, err := resolveGVK(ctx, mapper, gvk)
		if err != nil {
			return fmt.Errorf("mesh: resolve kind %s: %w", gvk, err)
		}
		namespaced := mapping.Scope.Name() == meta.RESTScopeNameNamespace
		switch {
		case namespaced && logicalNS == "":
			return fmt.Errorf("mesh: %s is namespaced and needs metadata.namespace", workName)
		case !namespaced && logicalNS != "":
			return fmt.Errorf(
				"mesh: %s is cluster-scoped and must not set metadata.namespace", workName,
			)
		case namespaced:
			nsRes, err := EnsureNamespace(sc, clusterName, logicalNS)
			if err != nil {
				return err
			}
			realNS, err := nsRes.Result(ctx)
			if err != nil {
				return err
			}
			obj.SetNamespace(realNS)
		}

		mergedLabels := maps.Clone(labels)
		if mergedLabels == nil {
			mergedLabels = map[string]string{}
		}
		mergedLabels[objects.ScenarioLabel] = sc.Suffix()
		if sc.RunID() != "" {
			mergedLabels[objects.RunLabel] = sc.RunID()
		}
		obj.SetLabels(mergedLabels)

		// refused is set when the server answered the create with an error: then it created
		// nothing, and the cleanup must not delete an object that existed before.
		var refused atomic.Bool
		name, ns := obj.GetName(), obj.GetNamespace()
		// Register before Create so an object stored on the server is still cleaned up if the
		// response is lost.
		sc.Cleanup("delete "+workName, func(ctx context.Context) error {
			if refused.Load() {
				return nil
			}
			del := &unstructured.Unstructured{}
			del.SetGroupVersionKind(gvk)
			del.SetName(name)
			del.SetNamespace(ns)
			return kube.DeleteIfExists(ctx, cl, del)
		})
		if err := cl.Create(ctx, obj); err != nil {
			var status apierrors.APIStatus
			if errors.As(err, &status) {
				refused.Store(true)
			}
			return fmt.Errorf("mesh: create %s: %w", workName, err)
		}
		sc.Logger().DebugContext(ctx, "applied object",
			"kind", gvk.Kind,
			"namespace", ns,
			"name", name,
			"status", "created")
		return nil
	})
}

// objectWorkName names the work of CreateObject. The group keeps two kinds with one name apart,
// for example the Istio and the Gateway API Gateway.
func objectWorkName(gvk schema.GroupVersionKind, logicalNS, name, cluster string) string {
	kind := gvk.Kind
	if gvk.Group != "" {
		kind += "." + gvk.Group
	}
	if logicalNS != "" {
		name = logicalNS + "/" + name
	}
	return fmt.Sprintf("object %s %s (%s)", kind, name, cluster)
}

// ValidateObject checks o and compiles its jq expression with the scenario's variables, so a
// bad expression or an unknown variable fails before any waiting.
func ValidateObject(sc *Scenario, o ObjectSpec) error {
	if sc == nil {
		return errors.New("mesh: scenario is nil")
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if sc.varsErr != nil {
		return sc.varsErr
	}
	if err := sc.checkLogical(o.ns); err != nil {
		return err
	}
	if o.expr == "" {
		return nil
	}
	expr, err := expandNamespaces(o.expr, sc.Suffix())
	if err != nil {
		return err
	}
	_, _, err = compileJQ(expr, sc.vars)
	return err
}

// CheckObject polls the object described by o with sc.Eventually until its jq expression produces
// exactly one value and that value is true. It is read-only (Get only).
func CheckObject(
	ctx context.Context,
	sc *Scenario,
	o ObjectSpec,
	opts ...scenario.PollOption,
) error {
	if sc == nil {
		return errors.New("mesh: scenario is nil")
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if sc.varsErr != nil {
		return sc.varsErr
	}
	expr, err := expandNamespaces(o.expr, sc.Suffix())
	if err != nil {
		return err
	}
	code, varVals, err := compileJQ(expr, sc.vars)
	if err != nil {
		return err
	}
	t, err := resolveObjectTarget(sc, o)
	if err != nil {
		return err
	}
	// The hint holds the expanded expression, so it runs in plain jq.
	hint := kubectlHint(sc.clusters.Context(t.cluster), t.ns, o.resource, o.name, expr, sc.vars)

	// The jq expression keeps two checks of one object apart in the log and the report.
	taskName := o.checkName(t.ns, "matches "+o.expr)
	desc := o.describe(t.ns)
	var mapping *meta.RESTMapping

	return sc.Eventually(ctx, taskName, func(ctx context.Context, try int) error {
		if mapping == nil {
			m, err := resolveAndCheckScope(ctx, t.mapper, o.resource, t.ns)
			if err != nil {
				o.logTry(ctx, sc, taskName, try, t.ns, "failed", "", err)
				return wrapHint(desc, err, hint)
			}
			mapping = m
		}

		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(mapping.GroupVersionKind)
		if err := t.client.Get(ctx, client.ObjectKey{Namespace: t.ns, Name: o.name}, u); err != nil {
			o.logTry(ctx, sc, taskName, try, t.ns, "failed", "", err)
			return fmt.Errorf("%s: %w; run: %s", desc, err, hint)
		}
		objMap, err := toJSONMap(u)
		if err != nil {
			o.logTry(ctx, sc, taskName, try, t.ns, "failed", "", err)
			return scenario.StopPolling(fmt.Errorf("%s: %w; run: %s", desc, err, hint))
		}
		return evalMatchTry(ctx, sc, o, taskName, desc, t.ns, hint, try, code, objMap, varVals)
	}, opts...)
}

// CheckObjectGone polls the object described by o with sc.Eventually until Get returns NotFound.
// It is read-only (Get only).
func CheckObjectGone(
	ctx context.Context,
	sc *Scenario,
	o ObjectSpec,
	opts ...scenario.PollOption,
) error {
	if sc == nil {
		return errors.New("mesh: scenario is nil")
	}
	if err := o.Validate(); err != nil {
		return err
	}
	t, err := resolveObjectTarget(sc, o)
	if err != nil {
		return err
	}
	hint := kubectlHint(sc.clusters.Context(t.cluster), t.ns, o.resource, o.name, "", nil)

	taskName := o.checkName(t.ns, "is gone")
	desc := o.describe(t.ns)
	var mapping *meta.RESTMapping

	return sc.Eventually(ctx, taskName, func(ctx context.Context, try int) error {
		if mapping == nil {
			m, err := resolveAndCheckScope(ctx, t.mapper, o.resource, t.ns)
			if err != nil {
				o.logTry(ctx, sc, taskName, try, t.ns, "failed", "", err)
				return wrapHint(desc, err, hint)
			}
			mapping = m
		}

		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(mapping.GroupVersionKind)
		err := t.client.Get(ctx, client.ObjectKey{Namespace: t.ns, Name: o.name}, u)
		if apierrors.IsNotFound(err) {
			o.logTry(ctx, sc, taskName, try, t.ns, "passed", "not found", nil)
			return nil
		}
		if err != nil {
			o.logTry(ctx, sc, taskName, try, t.ns, "failed", "", err)
			return fmt.Errorf("%s: %w; run: %s", desc, err, hint)
		}
		o.logTry(ctx, sc, taskName, try, t.ns, "failed", "exists", nil)
		return fmt.Errorf("%s: object still exists; run: %s", desc, hint)
	}, opts...)
}

func evalMatchTry(
	ctx context.Context,
	sc *Scenario,
	o ObjectSpec,
	taskName, desc, realNS, hint string,
	try int,
	code *gojq.Code,
	objMap map[string]any,
	varVals []any,
) error {
	iter := code.RunWithContext(ctx, objMap, varVals...)
	v1, ok1 := iter.Next()
	if !ok1 {
		o.logTry(ctx, sc, taskName, try, realNS, "failed", "no output", nil)
		return fmt.Errorf("%s: jq returned no output, want true; run: %s", desc, hint)
	}
	if jqErr, isErr := v1.(error); isErr {
		o.logTry(ctx, sc, taskName, try, realNS, "failed", "", jqErr)
		return wrapJQRuntimeErr(desc, jqErr, hint)
	}

	v2, ok2 := iter.Next()
	if ok2 {
		if jqErr, isErr := v2.(error); isErr {
			o.logTry(ctx, sc, taskName, try, realNS, "failed", "", jqErr)
			return wrapJQRuntimeErr(desc, jqErr, hint)
		}
		vals := []string{formatJQValue(v1), formatJQValue(v2)}
		more := false
		for {
			vn, okn := iter.Next()
			if !okn {
				break
			}
			if jqErr, isErr := vn.(error); isErr {
				o.logTry(ctx, sc, taskName, try, realNS, "failed", "", jqErr)
				return wrapJQRuntimeErr(desc, jqErr, hint)
			}
			if len(vals) == maxMultiValues {
				more = true
				break
			}
			vals = append(vals, formatJQValue(vn))
		}
		got := strings.Join(vals, ", ")
		if more {
			got += ", ..."
		}
		o.logTry(ctx, sc, taskName, try, realNS, "failed", got, nil)
		return fmt.Errorf(
			"%s: jq returned multiple values (%s), want single true; run: %s",
			desc, got, hint,
		)
	}

	if b, isBool := v1.(bool); isBool && b {
		o.logTry(ctx, sc, taskName, try, realNS, "passed", "true", nil)
		return nil
	}
	got := formatJQValue(v1)
	o.logTry(ctx, sc, taskName, try, realNS, "failed", got, nil)
	return fmt.Errorf("%s: jq returned %s, want true; run: %s", desc, got, hint)
}

// wrapJQRuntimeErr keeps a jq runtime error retryable: the object can still change, for
// example when a controller fills in the field that the expression reads.
func wrapJQRuntimeErr(desc string, jqErr error, hint string) error {
	return fmt.Errorf("%s: jq error: %w; run: %s", desc, jqErr, hint)
}

// wrapHint attaches desc and hint while preserving StopPolling when err is final.
func wrapHint(desc string, err error, hint string) error {
	if meta.IsAmbiguousError(err) {
		return scenario.StopPolling(
			fmt.Errorf("%s: %w (use <resource>.<group>); run: %s", desc, err, hint),
		)
	}
	wrapped := fmt.Errorf("%s: %w; run: %s", desc, err, hint)
	if meta.IsNoMatchError(err) || isScopeErr(err) {
		return scenario.StopPolling(wrapped)
	}
	return wrapped
}

type scopeError struct {
	msg string
}

func (e scopeError) Error() string { return e.msg }

func isScopeErr(err error) bool {
	var se scopeError
	return errors.As(err, &se)
}

func resolveAndCheckScope(
	ctx context.Context,
	mapper meta.RESTMapper,
	resource, realNS string,
) (*meta.RESTMapping, error) {
	m, err := resolveResource(ctx, mapper, resource)
	if err != nil {
		return nil, err
	}
	namespaced := m.Scope.Name() == meta.RESTScopeNameNamespace
	if namespaced && realNS == "" {
		return nil, scopeError{
			msg: fmt.Sprintf("resource %q is namespaced and needs a namespace", resource),
		}
	}
	if !namespaced && realNS != "" {
		return nil, scopeError{
			msg: fmt.Sprintf(
				"resource %q is cluster-scoped and must not set a namespace",
				resource,
			),
		}
	}
	return m, nil
}

// resolveResource resolves resource (singular, plural, short name, or with group/version) like
// kubectl does. On a no-match error it resets the mapper once and retries.
func resolveResource(
	ctx context.Context,
	mapper meta.RESTMapper,
	resource string,
) (*meta.RESTMapping, error) {
	key := strings.ToLower(strings.TrimSpace(resource))
	m, err := resolveMappingOnce(ctx, mapper, key)
	if err != nil && meta.IsNoMatchError(err) {
		resetMapper(ctx, mapper)
		m, err = resolveMappingOnce(ctx, mapper, key)
	}
	return m, err
}

func resolveMappingOnce(
	ctx context.Context,
	mapper meta.RESTMapper,
	resource string,
) (*meta.RESTMapping, error) {
	m := meta.ToRESTMapperWithContext(mapper)
	fullySpecifiedGVR, groupResource := schema.ParseResourceArg(resource)
	var gvk schema.GroupVersionKind
	if fullySpecifiedGVR != nil {
		var err error
		gvk, err = m.KindForWithContext(ctx, *fullySpecifiedGVR)
		if err != nil && !meta.IsNoMatchError(err) {
			return nil, err
		}
	}
	if gvk.Empty() {
		var err error
		gvk, err = m.KindForWithContext(ctx, groupResource.WithVersion(""))
		if err != nil {
			return nil, err
		}
	}
	return m.RESTMappingWithContext(ctx, gvk.GroupKind(), gvk.Version)
}

func resolveGVK(
	ctx context.Context,
	mapper meta.RESTMapper,
	gvk schema.GroupVersionKind,
) (*meta.RESTMapping, error) {
	m := meta.ToRESTMapperWithContext(mapper)
	mapping, err := m.RESTMappingWithContext(ctx, gvk.GroupKind(), gvk.Version)
	if err != nil && meta.IsNoMatchError(err) {
		resetMapper(ctx, mapper)
		mapping, err = m.RESTMappingWithContext(ctx, gvk.GroupKind(), gvk.Version)
	}
	return mapping, err
}

func resetMapper(ctx context.Context, mapper meta.RESTMapper) {
	if r, ok := mapper.(meta.ResettableRESTMapperWithContext); ok {
		r.ResetWithContext(ctx)
		return
	}
	if r, ok := mapper.(meta.ResettableRESTMapper); ok {
		r.Reset()
	}
}

func parseSingleObjectYAML(data []byte) (*unstructured.Unstructured, error) {
	reader := kubeyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	var found *unstructured.Unstructured
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse YAML: %w", err)
		}
		var raw map[string]any
		if err := kubeyaml.Unmarshal(doc, &raw); err != nil {
			return nil, fmt.Errorf("parse YAML: %w", err)
		}
		if len(raw) == 0 {
			continue
		}
		if found != nil {
			return nil, errors.New("YAML holds more than one object; want exactly one")
		}
		found = &unstructured.Unstructured{Object: raw}
	}
	if found == nil {
		return nil, errors.New("YAML holds no object")
	}
	return found, nil
}

func validateCreatedObject(obj *unstructured.Unstructured) error {
	var errs []error
	apiVersion := obj.GetAPIVersion()
	switch {
	case apiVersion == "":
		errs = append(errs, errors.New("apiVersion is required"))
	case strings.HasPrefix(apiVersion, "/") || strings.HasSuffix(apiVersion, "/"):
		errs = append(errs, fmt.Errorf("invalid apiVersion %q", apiVersion))
	default:
		gv, err := schema.ParseGroupVersion(apiVersion)
		if err != nil {
			errs = append(errs, fmt.Errorf("invalid apiVersion %q: %w", apiVersion, err))
		} else if strings.TrimSpace(gv.Version) == "" {
			errs = append(errs, fmt.Errorf("invalid apiVersion %q: version is empty", apiVersion))
		}
	}
	switch gvk := obj.GroupVersionKind(); {
	case gvk.Kind == "":
		errs = append(errs, errors.New("kind is required"))
	case gvk.Group == "" && gvk.Kind == "Namespace":
		errs = append(errs, errors.New(
			"a namespace belongs to the scenario; name it in a namespace column or in "+
				"metadata.namespace",
		))
	}
	if obj.GetGenerateName() != "" {
		errs = append(errs, errors.New(
			"metadata.generateName is not supported: set metadata.name; "+
				"the scenario namespace keeps names apart, and ${suffix} keeps "+
				"cluster-scoped names apart",
		))
	} else if obj.GetName() == "" {
		errs = append(errs, errors.New("metadata.name is required"))
	}
	return errors.Join(errs...)
}

// toJSONMap round-trips an unstructured object through JSON so every number is float64 (required
// by gojq). It keeps metadata.managedFields so checks see the same JSON as kubectl get -o json.
func toJSONMap(obj *unstructured.Unstructured) (map[string]any, error) {
	raw, err := json.Marshal(obj.Object)
	if err != nil {
		return nil, fmt.Errorf("marshal object JSON: %w", err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("unmarshal object JSON: %w", err)
	}
	return out, nil
}

// kubectlHint builds a copy-pasteable kubectl command that checks the same object.
// Empty kubeCtx omits --context; empty realNS omits -n; empty expr omits the jq pipeline. Each
// variable the expression uses becomes one jq --arg.
func kubectlHint(kubeCtx, realNS, resource, name, expr string, vars map[string]string) string {
	resource = strings.TrimSpace(resource)
	parts := []string{"kubectl"}
	if kubeCtx != "" {
		parts = append(parts, "--context", shellArg(kubeCtx))
	}
	if realNS != "" {
		parts = append(parts, "-n", shellArg(realNS))
	}
	parts = append(parts, "get", shellArg(resource), shellArg(name))
	if expr == "" {
		return strings.Join(parts, " ")
	}
	parts = append(parts, "-o", "json", "|", "jq")
	for _, vn := range usedVars(expr, vars) {
		parts = append(parts, "--arg", vn, shellQuote(vars[vn]))
	}
	parts = append(parts, "--", shellQuote(expr))
	return strings.Join(parts, " ")
}

// shellQuote wraps s in POSIX single quotes, escaping every ' as '\”.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func shellArg(s string) string {
	if isSafeShellWord(s) {
		return s
	}
	return shellQuote(s)
}

func isSafeShellWord(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		safe := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '/' || c == ':'
		if !safe {
			return false
		}
	}
	return true
}

func formatJQValue(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(raw)
}

// stringMapField reads metadata.<field> as a string map. A missing or null field is empty; a
// value that is not a string is an error, so a label is never dropped without a word.
func stringMapField(obj *unstructured.Unstructured, field string) (map[string]string, bool, error) {
	val, found, err := unstructured.NestedFieldNoCopy(obj.Object, "metadata", field)
	if err != nil || !found || val == nil {
		return nil, false, err
	}
	return unstructured.NestedStringMap(obj.Object, "metadata", field)
}
