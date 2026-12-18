// Command sweep lists or deletes left-over scenario namespaces and optional allowlisted
// cluster-scoped objects created by bdd-mesh. It is a dry run unless -delete is set.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/internal/objects"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

const pageLimit int64 = 500

// protectedNamespaces are never deleted or listed for deletion, even if labeled.
var protectedNamespaces = map[string]bool{
	"default":         true,
	"kube-system":     true,
	"kube-public":     true,
	"kube-node-lease": true,
	"istio-system":    true,
	"istio-ingress":   true,
}

var namespaceResource = sweepResource{
	gvk:         schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Namespace"},
	groupRes:    schema.GroupResource{Group: "", Resource: "namespaces"},
	display:     "namespaces",
	isNamespace: true,
}

type options struct {
	clustersPath   string
	cluster        string
	runID          string
	olderThan      time.Duration
	extraResources []string
	delete         bool
}

type sweepResource struct {
	gvk         schema.GroupVersionKind
	groupRes    schema.GroupResource
	display     string
	isNamespace bool
}

type summary struct {
	matched     int
	terminating int
	errors      int
}

// discoverFunc returns the server's preferred API resources for one cluster.
// Tests replace it with a static resource list.
type discoverFunc func(ctx context.Context, cluster string) ([]*metav1.APIResourceList, error)

type runner struct {
	loadClusters func(path string) (*mesh.Clusters, error)
	discover     discoverFunc
	now          func() time.Time
	stdout       io.Writer
	stderr       io.Writer
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	r := runner{
		loadClusters: mesh.LoadClusters,
		now:          time.Now,
		stdout:       os.Stdout,
		stderr:       os.Stderr,
	}
	os.Exit(r.run(ctx, os.Args[1:]))
}

func (r runner) run(ctx context.Context, args []string) int {
	opts, help, err := parseFlags(args, r.stderr)
	if help {
		return 0
	}
	if err != nil {
		fmt.Fprintf(r.stderr, "sweep: %v\n", err)
		return 1
	}

	cs, err := r.loadClusters(opts.clustersPath)
	if err != nil {
		fmt.Fprintf(r.stderr, "sweep: %v\n", err)
		return 1
	}

	targets := cs.Names()
	if opts.cluster != "" {
		if _, err := cs.Get(opts.cluster); err != nil {
			fmt.Fprintf(r.stderr, "sweep: %v\n", err)
			return 1
		}
		targets = []string{opts.cluster}
	}

	discover := r.discover
	if discover == nil {
		discover = func(ctx context.Context, cluster string) ([]*metav1.APIResourceList, error) {
			d, err := cs.Discovery(cluster)
			if err != nil {
				return nil, err
			}
			return discovery.ToDiscoveryInterfaceWithContext(d).
				ServerPreferredResourcesWithContext(ctx)
		}
	}

	nowFn := r.now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn()

	var total summary
	var allErrs []error

	for _, clusterName := range targets {
		cl, err := cs.Get(clusterName)
		if err != nil {
			allErrs = append(allErrs, fmt.Errorf("cluster %q: %w", clusterName, err))
			continue
		}

		resources := []sweepResource{namespaceResource}
		if len(opts.extraResources) > 0 {
			lists, discErr := discover(ctx, clusterName)
			if discErr != nil && !discovery.IsGroupDiscoveryFailedError(discErr) {
				// The extra kinds are unknown, but the namespaces can still be swept.
				allErrs = append(
					allErrs,
					fmt.Errorf("cluster %q: discovery: %w", clusterName, discErr),
				)
			} else if extras, err := resolveExtraResources(
				opts.extraResources, lists, discErr,
			); err != nil {
				allErrs = append(allErrs, fmt.Errorf("cluster %q: %w", clusterName, err))
			} else {
				resources = append(resources, extras...)
			}
		}

		s, errs := sweepCluster(ctx, clusterName, cl, resources, opts, now, r.stdout)
		total.matched += s.matched
		total.terminating += s.terminating
		allErrs = append(allErrs, errs...)
	}

	total.errors = len(allErrs)
	if opts.delete {
		fmt.Fprintf(
			r.stdout,
			"summary: %d deleted, %d terminating, %d errors\n",
			total.matched, total.terminating, total.errors,
		)
	} else {
		fmt.Fprintf(
			r.stdout,
			"summary: %d would delete, %d terminating, %d errors\n",
			total.matched, total.terminating, total.errors,
		)
	}

	if len(allErrs) > 0 {
		for _, err := range allErrs {
			fmt.Fprintf(r.stderr, "error: %v\n", err)
		}
		return 1
	}
	return 0
}

func parseFlags(args []string, stderr io.Writer) (opts options, help bool, err error) {
	fs := flag.NewFlagSet("sweep", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var extraRaw string
	fs.StringVar(&opts.clustersPath, "clusters", "clusters.yaml", "path to clusters.yaml")
	fs.StringVar(&opts.cluster, "cluster", "", "sweep only this named cluster")
	fs.StringVar(&opts.runID, "run", "", "only match objects with mesh.lab/run=<id>")
	fs.DurationVar(
		&opts.olderThan, "older-than", 0,
		"only match objects older than this duration (for example 2h)",
	)
	fs.StringVar(
		&extraRaw, "extra-resources", "",
		"comma-separated cluster-scoped resources to sweep (<resource.group>,...)",
	)
	fs.BoolVar(&opts.delete, "delete", false, "delete matching objects (default is dry run)")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(stderr)
			fs.Usage()
			return options{}, true, nil
		}
		return options{}, false, err
	}
	if fs.NArg() > 0 {
		return options{}, false, fmt.Errorf(
			"unexpected arguments: %s", strings.Join(fs.Args(), " "),
		)
	}

	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	if strings.TrimSpace(opts.clustersPath) == "" {
		return options{}, false, errors.New("-clusters must not be empty")
	}
	if set["cluster"] && strings.TrimSpace(opts.cluster) == "" {
		return options{}, false, errors.New("-cluster must not be empty")
	}
	if set["run"] && strings.TrimSpace(opts.runID) == "" {
		return options{}, false, errors.New("-run must not be empty")
	}
	if set["older-than"] && opts.olderThan <= 0 {
		return options{}, false, fmt.Errorf(
			"-older-than must be greater than zero, got %s", opts.olderThan,
		)
	}
	if !set["run"] && !set["older-than"] {
		return options{}, false, errors.New("at least one of -run or -older-than is required")
	}
	if extraRaw != "" {
		extras, err := parseExtraResources(extraRaw)
		if err != nil {
			return options{}, false, err
		}
		opts.extraResources = extras
	}
	return opts, false, nil
}

func parseExtraResources(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		item := strings.ToLower(strings.TrimSpace(p))
		if item == "" {
			return nil, fmt.Errorf("-extra-resources %q has an empty entry", raw)
		}
		if strings.Contains(item, "/") {
			return nil, fmt.Errorf("-extra-resources %q: subresources are not allowed", item)
		}
		gr := schema.ParseGroupResource(item)
		if isCRDName(gr.Resource) {
			return nil, fmt.Errorf(
				"refusing to sweep %q: customresourcedefinitions are never swept", item,
			)
		}
		out = append(out, item)
	}
	return out, nil
}

func isCRDName(name string) bool {
	switch strings.ToLower(name) {
	case "customresourcedefinitions", "customresourcedefinition", "crd", "crds":
		return true
	default:
		return false
	}
}

type discoveredResource struct {
	group   string
	version string
	res     metav1.APIResource
}

func resolveExtraResources(
	requested []string,
	lists []*metav1.APIResourceList,
	discErr error,
) ([]sweepResource, error) {
	var candidates []discoveredResource
	for _, list := range lists {
		if list == nil {
			continue
		}
		gv, err := schema.ParseGroupVersion(list.GroupVersion)
		if err != nil {
			continue
		}
		for _, r := range list.APIResources {
			if strings.Contains(r.Name, "/") {
				continue
			}
			group := r.Group
			if group == "" {
				group = gv.Group
			}
			version := r.Version
			if version == "" {
				version = gv.Version
			}
			candidates = append(candidates, discoveredResource{
				group:   group,
				version: version,
				res:     r,
			})
		}
	}

	seen := map[schema.GroupResource]bool{namespaceResource.groupRes: true}
	out := make([]sweepResource, 0, len(requested))

	for _, req := range requested {
		gr := schema.ParseGroupResource(req)
		var matches []discoveredResource
		for _, c := range candidates {
			if gr.Group != "" && !strings.EqualFold(c.group, gr.Group) {
				continue
			}
			if matchesResourceName(c.res, gr.Resource) {
				matches = append(matches, c)
			}
		}
		if len(matches) == 0 {
			if discErr != nil {
				return nil, fmt.Errorf(
					"resource %q not found (discovery incomplete: %w)", req, discErr,
				)
			}
			return nil, fmt.Errorf("resource %q not found in server discovery", req)
		}
		if len(matches) > 1 {
			groups := make([]string, len(matches))
			for i, m := range matches {
				groups[i] = schema.GroupResource{Group: m.group, Resource: m.res.Name}.String()
			}
			slices.Sort(groups)
			return nil, fmt.Errorf(
				"resource %q matches more than one group (%s): use <resource>.<group>",
				req, strings.Join(groups, ", "),
			)
		}

		m := matches[0]
		if strings.EqualFold(m.res.Name, "customresourcedefinitions") ||
			strings.EqualFold(m.res.Kind, "CustomResourceDefinition") {
			return nil, fmt.Errorf(
				"refusing to sweep %q: customresourcedefinitions are never swept", req,
			)
		}
		if m.res.Namespaced {
			return nil, fmt.Errorf(
				"resource %q is namespaced: "+
					"sweep handles only namespaces and cluster-scoped resources",
				req,
			)
		}
		if !slices.Contains(m.res.Verbs, "list") || !slices.Contains(m.res.Verbs, "delete") {
			return nil, fmt.Errorf("resource %q does not support list and delete", req)
		}

		resolvedGR := schema.GroupResource{Group: m.group, Resource: m.res.Name}
		if seen[resolvedGR] {
			continue
		}
		seen[resolvedGR] = true
		out = append(out, sweepResource{
			gvk:      schema.GroupVersionKind{Group: m.group, Version: m.version, Kind: m.res.Kind},
			groupRes: resolvedGR,
			display:  resolvedGR.String(),
		})
	}
	return out, nil
}

func matchesResourceName(r metav1.APIResource, want string) bool {
	if strings.EqualFold(r.Name, want) {
		return true
	}
	if r.SingularName != "" && strings.EqualFold(r.SingularName, want) {
		return true
	}
	for _, s := range r.ShortNames {
		if strings.EqualFold(s, want) {
			return true
		}
	}
	return false
}

func sweepCluster(
	ctx context.Context,
	clusterName string,
	cl client.Client,
	resources []sweepResource,
	opts options,
	now time.Time,
	stdout io.Writer,
) (summary, []error) {
	var sum summary
	var errs []error

	for _, res := range resources {
		// List every page first, then delete: deleting while paging can expire the
		// continue token on a large backlog and miss the remaining pages.
		var items []unstructured.Unstructured
		listed := true
		var continueToken string
		for {
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(schema.GroupVersionKind{
				Group:   res.gvk.Group,
				Version: res.gvk.Version,
				Kind:    res.gvk.Kind + "List",
			})
			listOpts := []client.ListOption{
				client.HasLabels{objects.ScenarioLabel},
				client.Limit(pageLimit),
			}
			if opts.runID != "" {
				listOpts = append(listOpts, client.MatchingLabels{objects.RunLabel: opts.runID})
			}
			if continueToken != "" {
				listOpts = append(listOpts, client.Continue(continueToken))
			}

			if err := cl.List(ctx, list, listOpts...); err != nil {
				errs = append(errs, fmt.Errorf(
					"cluster %q: list %s: %w", clusterName, res.display, err,
				))
				listed = false
				break
			}
			items = append(items, list.Items...)
			continueToken = list.GetContinue()
			if continueToken == "" {
				break
			}
		}
		if !listed {
			continue
		}

		slices.SortFunc(items, func(a, b unstructured.Unstructured) int {
			return strings.Compare(a.GetName(), b.GetName())
		})

		{
			for i := range items {
				item := &items[i]
				if !matchesObject(item, res, opts, now) {
					continue
				}
				scenario := item.GetLabels()[objects.ScenarioLabel]
				runVal := item.GetLabels()[objects.RunLabel]
				if runVal == "" {
					runVal = "-"
				}
				age := formatAge(now, item.GetCreationTimestamp().Time)

				if isTerminating(item) {
					sum.terminating++
					fmt.Fprintf(
						stdout,
						"terminating %s %s %s (scenario %s, run %s, age %s)\n",
						clusterName, res.display, item.GetName(), scenario, runVal, age,
					)
					continue
				}

				if !opts.delete {
					sum.matched++
					fmt.Fprintf(
						stdout,
						"would delete %s %s %s (scenario %s, run %s, age %s)\n",
						clusterName, res.display, item.GetName(), scenario, runVal, age,
					)
					continue
				}

				// Check every safety rule again on the object itself right before deleting.
				if !matchesObject(item, res, opts, now) || isTerminating(item) {
					continue
				}
				if err := deleteObject(ctx, cl, res, item); err != nil {
					errs = append(errs, fmt.Errorf(
						"cluster %q: delete %s %s: %w",
						clusterName, res.display, item.GetName(), err,
					))
					continue
				}
				sum.matched++
				fmt.Fprintf(
					stdout,
					"deleted %s %s %s (scenario %s, run %s, age %s)\n",
					clusterName, res.display, item.GetName(), scenario, runVal, age,
				)
			}
		}
	}
	return sum, errs
}

func matchesObject(
	item *unstructured.Unstructured,
	res sweepResource,
	opts options,
	now time.Time,
) bool {
	if res.isNamespace && protectedNamespaces[item.GetName()] {
		return false
	}
	labels := item.GetLabels()
	if labels[objects.ScenarioLabel] == "" {
		return false
	}
	if opts.runID != "" && labels[objects.RunLabel] != opts.runID {
		return false
	}
	if opts.olderThan > 0 {
		created := item.GetCreationTimestamp().Time
		if created.IsZero() || !created.Before(now.Add(-opts.olderThan)) {
			return false
		}
	}
	return true
}

func isTerminating(item *unstructured.Unstructured) bool {
	ts := item.GetDeletionTimestamp()
	return ts != nil && !ts.IsZero()
}

func deleteObject(
	ctx context.Context,
	cl client.Client,
	res sweepResource,
	item *unstructured.Unstructured,
) error {
	del := &unstructured.Unstructured{}
	del.SetGroupVersionKind(res.gvk)
	del.SetName(item.GetName())
	delOpts := []client.DeleteOption{
		client.PropagationPolicy(metav1.DeletePropagationBackground),
	}
	uid := item.GetUID()
	if uid == "" {
		// Without a UID the delete could hit a newer object with the same name.
		return errors.New("the object has no UID, so it is not deleted")
	}
	delOpts = append(delOpts, client.Preconditions{UID: &uid})
	err := cl.Delete(ctx, del, delOpts...)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func formatAge(now, created time.Time) string {
	if created.IsZero() {
		return "unknown"
	}
	age := now.Sub(created)
	if age < 0 {
		age = 0
	}
	if age < time.Second {
		return age.Round(time.Millisecond).String()
	}
	return age.Round(time.Second).String()
}
