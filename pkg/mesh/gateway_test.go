package mesh

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

func gatewayScenario(t *testing.T, addr string, logger *slog.Logger) *Scenario {
	t.Helper()
	sc := NewScenario(
		t.Context(),
		nil,
		Options{
			Scenario: scenario.Options{Timeout: time.Minute, Logger: logger},
			Gateway:  GatewayConfig{Address: addr},
		},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	return sc
}

func TestGatewayRequestBuilderAndName(t *testing.T) {
	base := Gateway()
	withGet := base.GET("echo.example.com", "/get")
	withStatus := withGet.Expect(200)
	if base.host != "" || base.path != "" || base.status != 0 {
		t.Errorf("builder changed base: %+v", base)
	}
	if withGet.status != 0 {
		t.Errorf("builder changed middle copy: %+v", withGet)
	}
	wantName := "check gateway GET echo.example.com/get wants 200"
	if got := withStatus.Name(); got != wantName {
		t.Errorf("Name = %q, want %q", got, wantName)
	}
	if got := withStatus.MaxTime(); got != DefaultCallTimeout {
		t.Errorf("MaxTime = %s, want %s", got, DefaultCallTimeout)
	}
}

func TestGatewayRequestValidate(t *testing.T) {
	cases := map[string]struct {
		req  GatewayRequest
		want string
	}{
		"empty host":  {Gateway().GET("", "/get").Expect(200), "host is required"},
		"host scheme": {Gateway().GET("http://a.example.com", "/get").Expect(200), "scheme"},
		"host port":   {Gateway().GET("a.example.com:80", "/get").Expect(200), "port"},
		"host path":   {Gateway().GET("a.example.com/get", "/get").Expect(200), "path"},
		"host uppercase": {
			Gateway().GET("Echo.example.com", "/get").Expect(200),
			"Echo.example.com",
		},
		"host bad char":  {Gateway().GET("bad_host.example.com", "/get").Expect(200), "bad_host"},
		"bad path":       {Gateway().GET("a.example.com", "get").Expect(200), "must start with /"},
		"bad url path":   {Gateway().GET("a.example.com", "/bad%ZZ").Expect(200), "is invalid"},
		"missing status": {Gateway().GET("a.example.com", "/get"), "add Expect"},
		"status too high": {
			Gateway().GET("a.example.com", "/get").Expect(600),
			"not an HTTP status",
		},
		"neg timeout": {
			Gateway().GET("a.example.com", "/get").Expect(200).Timeout(-time.Second),
			"negative",
		},
		"tiny timeout": {
			Gateway().GET("a.example.com", "/get").Expect(200).Timeout(time.Microsecond),
			"at least",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := tc.req.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestGatewayConfigValidateAndDefaults(t *testing.T) {
	def := (GatewayConfig{}).WithDefaults()
	if def.Service != DefaultGatewayService || def.Port != DefaultGatewayPort {
		t.Errorf("defaults = %+v", def)
	}
	for _, good := range []GatewayConfig{
		{},
		{Address: "127.0.0.1:8080"},
		{Address: "[::1]:8080"},
		{Address: "gw.example.com:80", Service: "ns/gw", Port: 8080},
	} {
		if err := good.Validate(); err != nil {
			t.Errorf("Validate(%+v) = %v, want nil", good, err)
		}
	}
	for name, bad := range map[string]GatewayConfig{
		"scheme in address":  {Address: "http://127.0.0.1:8080"},
		"user in address":    {Address: "user@127.0.0.1:8080"},
		"signed port":        {Address: "127.0.0.1:+80"},
		"missing port":       {Address: "127.0.0.1"},
		"missing host":       {Address: ":8080"},
		"port zero":          {Address: "127.0.0.1:0"},
		"path in address":    {Address: "127.0.0.1:8080/x"},
		"bad service format": {Service: "istio-ingress"},
		"port out of range":  {Port: 70000},
	} {
		if err := bad.Validate(); err == nil {
			t.Errorf("%s: Validate(%+v) = nil, want error", name, bad)
		}
	}
}

func TestCheckGatewayNilAndInvalidAddress(t *testing.T) {
	req := Gateway().GET("echo.example.com", "/get").Expect(200)
	if err := CheckGateway(t.Context(), nil, req); err == nil {
		t.Error("CheckGateway(nil): want error")
	}
	sc := gatewayScenario(t, "http://127.0.0.1:8080", nil)
	if err := CheckGateway(t.Context(), sc, req); err == nil ||
		!strings.Contains(err.Error(), "no scheme") {
		t.Errorf("invalid address = %v, want scheme error", err)
	}
}

func TestCheckGatewaySendsHostAndPassesAfter503(t *testing.T) {
	var calls atomic.Int32
	var gotHost atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost.Store(r.Host)
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.Host == "echo.example.com" && r.URL.Path == "/get" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sc := gatewayScenario(t, srv.Listener.Addr().String(), logger)

	err := CheckGateway(
		t.Context(),
		sc,
		Gateway().GET("echo.example.com", "/get").Expect(200),
		scenario.Every(time.Millisecond),
		scenario.Within(5*time.Second),
	)
	if err != nil {
		t.Fatalf("CheckGateway: %v", err)
	}
	if calls.Load() != 2 {
		t.Errorf("calls = %d, want 2", calls.Load())
	}
	if host, _ := gotHost.Load().(string); host != "echo.example.com" {
		t.Errorf("Host header = %q, want echo.example.com", host)
	}
	log := buf.String()
	for _, want := range []string{
		`msg="poll try"`, "try=1", "got=503", "try=2", "got=200",
		"host=echo.example.com", "want=200", `msg="check passed"`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q:\n%s", want, log)
		}
	}
}

func TestCheckGatewayDoesNotFollowRedirect(t *testing.T) {
	var targetHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/dest" {
			targetHits.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, "/dest", http.StatusFound)
	}))
	defer srv.Close()

	sc := gatewayScenario(t, srv.Listener.Addr().String(), nil)
	if err := CheckGateway(
		t.Context(),
		sc,
		Gateway().GET("echo.example.com", "/start").Expect(http.StatusFound),
		scenario.Every(time.Millisecond),
		scenario.Within(time.Second),
	); err != nil {
		t.Fatalf("expecting 302: %v", err)
	}
	if targetHits.Load() != 0 {
		t.Fatalf("redirect target was hit %d times, want 0", targetHits.Load())
	}

	err := CheckGateway(
		t.Context(),
		sc,
		Gateway().GET("echo.example.com", "/start").Expect(http.StatusOK),
		scenario.Every(time.Hour),
		scenario.Within(20*time.Millisecond),
	)
	if err == nil || !strings.Contains(err.Error(), "want HTTP 200, got HTTP 302") {
		t.Fatalf("error = %v, want got HTTP 302", err)
	}
	if targetHits.Load() != 0 {
		t.Fatalf("redirect target was hit %d times, want 0", targetHits.Load())
	}
}

func TestCheckGatewayFailureAndTransportErrorLogs(t *testing.T) {
	t.Run("wrong status", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		sc := gatewayScenario(t, srv.Listener.Addr().String(), logger)

		err := CheckGateway(
			t.Context(),
			sc,
			Gateway().GET("echo.example.com", "/get").Expect(200),
			scenario.Every(time.Hour),
			scenario.Within(20*time.Millisecond),
		)
		if err == nil || !strings.Contains(err.Error(), "want HTTP 200, got HTTP 404") {
			t.Fatalf("error = %v, want got HTTP 404", err)
		}
		log := buf.String()
		if n := strings.Count(log, `level=ERROR msg="check failed"`); n != 1 {
			t.Errorf("check failed ERROR count = %d, want 1:\n%s", n, log)
		}
		for _, want := range []string{`msg="poll try"`, "host=echo.example.com", "got=404"} {
			if !strings.Contains(log, want) {
				t.Errorf("log lacks %q:\n%s", want, log)
			}
		}
	})

	t.Run("transport error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedAddr := srv.Listener.Addr().String()
		srv.Close()

		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		sc := gatewayScenario(t, closedAddr, logger)

		err := CheckGateway(
			t.Context(),
			sc,
			Gateway().GET("echo.example.com", "/get").Expect(200),
			scenario.Every(time.Hour),
			scenario.Within(50*time.Millisecond),
		)
		if err == nil ||
			!strings.Contains(err.Error(), "check gateway GET echo.example.com/get") {
			t.Fatalf("error = %v, want transport error naming the check", err)
		}
		log := buf.String()
		if !strings.Contains(log, `msg="poll try"`) || !strings.Contains(log, "err=") {
			t.Errorf("log should contain poll try with err:\n%s", log)
		}
		if strings.Contains(log, " got=") {
			t.Errorf("transport error poll try should not log got:\n%s", log)
		}
	})
}

func TestGatewayDoHTTPStopsPollingOnBadRequest(t *testing.T) {
	sc := gatewayScenario(t, "127.0.0.1:8080", nil)
	httpClient, closeClient := newGatewayHTTPClient()
	defer closeClient()

	req := Gateway().GET("echo.example.com", "/get").Expect(200)
	tries := 0
	err := sc.Eventually(t.Context(), req.Name(), func(ctx context.Context, try int) error {
		tries++
		return req.doHTTP(ctx, ctx, sc, httpClient, "bad\x7faddr", try)
	}, scenario.Every(time.Millisecond), scenario.Within(time.Second))
	if err == nil {
		t.Fatal("want error from bad request URL")
	}
	if tries != 1 {
		t.Errorf("tries = %d, want 1 (StopPolling on NewRequestWithContext error)", tries)
	}
}

type fakeTunnel struct {
	addr    string
	onClose func()
}

func (f *fakeTunnel) Address() string { return f.addr }
func (f *fakeTunnel) Close() {
	if f.onClose != nil {
		f.onClose()
	}
}

func gatewayTestSvc() *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "istio-ingress", Namespace: "istio-ingress"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"istio": "ingress"},
			Ports: []corev1.ServicePort{{
				Name:       "http2",
				Port:       80,
				TargetPort: intstr.FromInt32(80),
			}},
		},
	}
}

func gatewayTestPod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "istio-ingress",
			Labels:    map[string]string{"istio": "ingress"},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

func TestCheckGatewayForwardedPerTryTunnelAndRetry(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	cs := testClusters(t, gatewayTestSvc(), gatewayTestPod("gw-1"))
	cl, err := cs.Get("cluster-1")
	if err != nil {
		t.Fatal(err)
	}
	sc := NewScenario(
		t.Context(),
		cs,
		Options{Scenario: scenario.Options{Timeout: time.Minute, Logger: logger}},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })

	var opened, closed, active atomic.Int32
	open := func(_ context.Context, target kube.PortForwardTarget) (tunnel, error) {
		if active.Load() != 0 {
			t.Errorf("previous tunnel still open when try %d started", opened.Load()+1)
		}
		n := opened.Add(1)
		if n == 1 {
			return nil, fmt.Errorf(
				"port-forward to %s/%s: dial failed", target.Namespace, target.Pod,
			)
		}
		active.Add(1)
		return &fakeTunnel{
			addr: srv.Listener.Addr().String(),
			onClose: func() {
				active.Add(-1)
				closed.Add(1)
			},
		}, nil
	}

	err = checkGatewayForwarded(
		t.Context(),
		sc,
		Gateway().GET("echo.example.com", "/get").Expect(200),
		cl,
		"istio-ingress",
		"istio-ingress",
		80,
		open,
		scenario.Every(time.Millisecond),
		scenario.Within(5*time.Second),
	)
	if err != nil {
		t.Fatalf("checkGatewayForwarded: %v", err)
	}
	if opened.Load() != 3 || closed.Load() != 2 || active.Load() != 0 {
		t.Errorf(
			"tunnels opened=%d closed=%d active=%d, want 3/2/0",
			opened.Load(), closed.Load(), active.Load(),
		)
	}
	for _, l := range sc.Report().Lines {
		if l.Kind == "work" || l.Kind == "cleanup" {
			t.Errorf("unexpected scenario-wide line: %+v", l)
		}
	}
	log := buf.String()
	for _, want := range []string{
		"try=1", "port-forward to istio-ingress/gw-1: dial failed",
		"try=2", "got=503",
		"try=3", "got=200",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q:\n%s", want, log)
		}
	}
}

func TestCheckGatewayForwardedResolvesInsideEachTry(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// Try 1 sees no Ready pod; try 2 sees gw-1 whose tunnel fails and is replaced by gw-2;
	// try 3 resolves gw-2 and passes.
	sc, base := fakeSc(t, gatewayTestSvc())
	var lists atomic.Int32
	cl := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		List: func(
			ctx context.Context,
			c client.WithWatch,
			list client.ObjectList,
			opts ...client.ListOption,
		) error {
			if lists.Add(1) == 2 {
				if err := c.Create(ctx, gatewayTestPod("gw-1")); err != nil {
					return err
				}
			}
			return c.List(ctx, list, opts...)
		},
	})

	var seenPods []string
	open := func(ctx context.Context, target kube.PortForwardTarget) (tunnel, error) {
		seenPods = append(seenPods, target.Pod)
		if target.Pod == "gw-1" {
			if err := base.Delete(ctx, gatewayTestPod("gw-1")); err != nil {
				t.Fatal(err)
			}
			if err := base.Create(ctx, gatewayTestPod("gw-2")); err != nil {
				t.Fatal(err)
			}
			return nil, fmt.Errorf(
				"port-forward to %s/%s: broken pod", target.Namespace, target.Pod,
			)
		}
		return &fakeTunnel{addr: srv.Listener.Addr().String()}, nil
	}

	err := checkGatewayForwarded(
		t.Context(),
		sc,
		Gateway().GET("echo.example.com", "/get").Expect(200),
		cl,
		"istio-ingress",
		"istio-ingress",
		80,
		open,
		scenario.Every(time.Millisecond),
		scenario.Within(5*time.Second),
	)
	if err != nil {
		t.Fatalf("checkGatewayForwarded: %v", err)
	}
	if want := []string{"gw-1", "gw-2"}; !slices.Equal(seenPods, want) {
		t.Errorf("pods tried = %v, want %v", seenPods, want)
	}
}

func TestCheckGatewayForwardedSlowServerReportsDeadlineExceeded(t *testing.T) {
	unblock := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-unblock
		w.WriteHeader(http.StatusOK)
	}))
	defer func() {
		close(unblock)
		srv.Close()
	}()

	sc, cl := fakeSc(t, gatewayTestSvc(), gatewayTestPod("gw-1"))
	var tunnelCanceledDuringReq atomic.Bool
	open := func(tunnelCtx context.Context, _ kube.PortForwardTarget) (tunnel, error) {
		return &fakeTunnel{
			addr: srv.Listener.Addr().String(),
			onClose: func() {
				if tunnelCtx.Err() != nil {
					tunnelCanceledDuringReq.Store(true)
				}
			},
		}, nil
	}

	err := checkGatewayForwarded(
		t.Context(),
		sc,
		Gateway().GET("echo.example.com", "/slow").Expect(200).Timeout(30*time.Millisecond),
		cl,
		"istio-ingress",
		"istio-ingress",
		80,
		open,
		scenario.Every(time.Hour),
		scenario.Within(200*time.Millisecond),
	)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
	if tunnelCanceledDuringReq.Load() {
		t.Error("tunnel context was canceled before request timeout closed the tunnel")
	}
}
