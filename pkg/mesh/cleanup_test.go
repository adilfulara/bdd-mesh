package mesh

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// order records the HTTP calls in the order they happen.
type order struct {
	mu   sync.Mutex
	list []string
}

func (o *order) add(s string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.list = append(o.list, s)
}

func (o *order) get() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.list)
}

// A cleanup can undo anything. This one sends an HTTP DELETE. It runs before the namespace
// cleanup that was registered earlier, and it runs while the namespace still exists.
func TestNonKubernetesCleanupRunsBeforeEarlierNamespaceCleanup(t *testing.T) {
	sc, cl := fakeSc(t)
	nsRes, err := EnsureNamespace(sc, "cluster-1", "ns-server")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nsRes.Result(t.Context()); err != nil {
		t.Fatal(err)
	}
	var o order
	nsKey := client.ObjectKey{Name: sc.Namespace("ns-server")}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		err := cl.Get(r.Context(), nsKey, &corev1.Namespace{})
		o.add(r.Method + " " + r.URL.Path + " nsExists=" + boolText(err == nil))
		rw.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	// The step POSTed a record, so it registers the DELETE.
	sc.Cleanup("delete record 7", func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, srv.URL+"/records/7", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		return resp.Body.Close()
	})
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := o.get(); !slices.Equal(got, []string{"DELETE /records/7 nsExists=true"}) {
		t.Errorf("http calls = %v", got)
	}
	var cleanups []string
	for _, l := range sc.Report().Lines {
		if l.Kind == "cleanup" {
			cleanups = append(cleanups, l.Name)
		}
	}
	want := []string{"delete record 7", "delete namespace ns-server (cluster-1)"}
	if !slices.Equal(cleanups, want) {
		t.Errorf("cleanups = %v, want %v", cleanups, want)
	}
	err = cl.Get(t.Context(), nsKey, &corev1.Namespace{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("namespace: want NotFound after teardown, got %v", err)
	}
}

func boolText(b bool) string {
	if b {
		return "true"
	}
	return "false"
}
