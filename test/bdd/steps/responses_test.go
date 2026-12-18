package steps

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cucumber/godog"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func readyPod(sc *mesh.Scenario, w mesh.Workload) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      w.Name() + "-1",
			Namespace: sc.Namespace(w.Namespace()),
			Labels:    w.Labels(),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: w.Container(), Ready: true},
				{Name: "istio-proxy", Ready: true},
			},
		},
	}
}

func makeTable(t *testing.T, rows ...[]string) *godog.Table {
	t.Helper()
	type cell struct {
		Value string `json:"value"`
	}
	type row struct {
		Cells []cell `json:"cells"`
	}
	var payload struct {
		Rows []row `json:"rows"`
	}
	for _, r := range rows {
		var cells []cell
		for _, v := range r {
			cells = append(cells, cell{Value: v})
		}
		payload.Rows = append(payload.Rows, row{Cells: cells})
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	var tbl godog.Table
	if err := json.Unmarshal(raw, &tbl); err != nil {
		t.Fatal(err)
	}
	return &tbl
}

func TestRequestForAppliesCallTimeout(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(clientgoscheme.Scheme).Build()
	cs, err := mesh.NewClusters("cluster-1", map[string]client.Client{"cluster-1": cl})
	if err != nil {
		t.Fatal(err)
	}
	sc := mesh.NewScenario(
		t.Context(),
		cs,
		mesh.Options{Scenario: scenario.Options{Timeout: time.Minute}},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })

	for _, w := range []mesh.Workload{
		mesh.CurlClient("curl").In("ns-client"),
		mesh.EchoServer("echo").In("ns-server"),
	} {
		if err := cl.Create(t.Context(), readyPod(sc, w)); err != nil {
			t.Fatal(err)
		}
		if _, err := mesh.Deploy(sc, w); err != nil {
			t.Fatal(err)
		}
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	row := map[string]string{"from": "curl", "to": "echo", "path": "/get", "status": "200"}
	req, err := requestFor(t.Context(), sc, row, Timeouts{Call: 1500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if got := req.MaxTime(); got != 1500*time.Millisecond {
		t.Errorf("request timeout = %s, want 1.5s from the config", got)
	}
}

func TestResponsesEventuallyFailsFastBeforeWait(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(clientgoscheme.Scheme).Build()
	cs, err := mesh.NewClusters("cluster-1", map[string]client.Client{"cluster-1": cl})
	if err != nil {
		t.Fatal(err)
	}
	sc := mesh.NewScenario(
		t.Context(),
		cs,
		mesh.Options{Scenario: scenario.Options{Timeout: time.Minute}},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })

	// Start work that blocks until scenario ends: bad rows must fail without waiting for it.
	if err := sc.Go("slow-setup", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, mesh.CurlClient("curl").In("ns-client")); err != nil {
		t.Fatal(err)
	}
	if _, err := mesh.Deploy(sc, mesh.EchoServer("echo").In("ns-server")); err != nil {
		t.Fatal(err)
	}

	ctx := mesh.WithScenario(t.Context(), sc)
	missingTbl := makeTable(
		t,
		[]string{"from", "to", "path", "status"},
		[]string{"curl", "typo", "/", "200"},
	)
	if _, err := responsesEventually(ctx, missingTbl, DefaultConfig().Timeouts); !errors.Is(
		err, scenario.ErrNotFound,
	) {
		t.Fatalf("missing workload err = %v, want ErrNotFound before Wait", err)
	}

	badStatusTbl := makeTable(
		t,
		[]string{"from", "to", "path", "status"},
		[]string{"curl", "echo", "/", "not-a-code"},
	)
	if _, err := responsesEventually(ctx, badStatusTbl, DefaultConfig().Timeouts); err == nil ||
		!strings.Contains(err.Error(), `status "not-a-code"`) {
		t.Fatalf("bad status err = %v, want status parse error before Wait", err)
	}
}
