package mesh

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

const (
	// DefaultGatewayService is the default ingress gateway Service ("<namespace>/<name>").
	DefaultGatewayService = "istio-ingress/istio-ingress"
	// DefaultGatewayPort is the default ingress gateway Service port.
	DefaultGatewayPort int32 = 80
)

// GatewayConfig tells gateway checks how to reach the ingress gateway. When Address is set,
// checks send HTTP requests directly to Address (host:port, no scheme). When Address is empty,
// checks port-forward to Service on Port on the default cluster.
type GatewayConfig struct {
	Address string // optional "host:port", no scheme
	Service string // "<namespace>/<name>"; empty means DefaultGatewayService
	Port    int32  // Service port; 0 means DefaultGatewayPort
}

// WithDefaults returns a copy of c with empty Service and non-positive Port filled from the
// defaults.
func (c GatewayConfig) WithDefaults() GatewayConfig {
	if c.Service == "" {
		c.Service = DefaultGatewayService
	}
	if c.Port <= 0 {
		c.Port = DefaultGatewayPort
	}
	return c
}

// Validate checks that any configured Address, Service and Port are well formed.
func (c GatewayConfig) Validate() error {
	var errs []error
	if c.Address != "" {
		if err := validateAddress(c.Address); err != nil {
			errs = append(errs, err)
		}
	}
	if c.Service != "" {
		if _, _, err := splitService(c.Service); err != nil {
			errs = append(errs, err)
		}
	}
	if c.Port < 0 || c.Port > 65535 {
		errs = append(errs, fmt.Errorf("gateway port %d must be between 1 and 65535", c.Port))
	}
	if len(errs) == 0 {
		return nil
	}
	return fmt.Errorf("mesh: %w", errors.Join(errs...))
}

// GatewayRequest is one HTTP request sent through the cluster's ingress gateway.
type GatewayRequest struct {
	host    string
	path    string
	status  int
	timeout time.Duration // zero means DefaultCallTimeout (5s)
}

// Gateway starts a request sent through the cluster's ingress gateway.
func Gateway() GatewayRequest { return GatewayRequest{} }

// GET sets the Host header and request path.
func (r GatewayRequest) GET(host, path string) GatewayRequest {
	r.host, r.path = host, path
	return r
}

// Expect sets the HTTP status code that makes the request pass.
func (r GatewayRequest) Expect(status int) GatewayRequest {
	r.status = status
	return r
}

// Timeout sets the per-try HTTP timeout. Zero means DefaultCallTimeout (5s).
func (r GatewayRequest) Timeout(d time.Duration) GatewayRequest {
	r.timeout = d
	return r
}

// MaxTime returns the per-try HTTP timeout: the Timeout value, or DefaultCallTimeout (5s).
func (r GatewayRequest) MaxTime() time.Duration {
	if r.timeout == 0 {
		return DefaultCallTimeout
	}
	return r.timeout
}

// Status returns the expected HTTP status code.
func (r GatewayRequest) Status() int { return r.status }

// Name returns the plain check name, for example
// "check gateway GET echo.example.com/get wants 200".
func (r GatewayRequest) Name() string {
	return fmt.Sprintf("check gateway GET %s%s wants %d", r.host, r.path, r.status)
}

// Validate reports every problem with the gateway request at once.
func (r GatewayRequest) Validate() error {
	var errs []error
	if err := ValidateGatewayHost(r.host); err != nil {
		errs = append(errs, err)
	}
	if !strings.HasPrefix(r.path, "/") {
		errs = append(errs, fmt.Errorf("path %q must start with /", r.path))
	} else if _, err := url.Parse("http://x" + r.path); err != nil {
		errs = append(errs, fmt.Errorf("path %q is invalid: %w", r.path, err))
	}
	if r.status < 100 || r.status > 599 {
		errs = append(
			errs,
			fmt.Errorf("expected status %d is not an HTTP status: add Expect", r.status),
		)
	}
	if r.timeout < 0 {
		errs = append(errs, fmt.Errorf("timeout %s must not be negative", r.timeout))
	}
	if r.timeout > 0 && r.timeout < minCallTimeout {
		errs = append(
			errs,
			fmt.Errorf("timeout %s must be zero or at least %s", r.timeout, minCallTimeout),
		)
	}
	if len(errs) == 0 {
		return nil
	}
	return fmt.Errorf("mesh: %s: %w", r.describe(), errors.Join(errs...))
}

func (r GatewayRequest) describe() string {
	return fmt.Sprintf("gateway GET %s%s", r.host, r.path)
}

// ValidateGatewayHost checks that host is a valid DNS-1123 subdomain with no scheme, port or path.
func ValidateGatewayHost(host string) error {
	switch {
	case host == "":
		return errors.New("host is required")
	case strings.Contains(host, "://"):
		return fmt.Errorf("host %q must not include a scheme", host)
	case strings.ContainsAny(host, "/?#"):
		return fmt.Errorf("host %q must not include a path", host)
	case strings.Contains(host, ":"):
		return fmt.Errorf("host %q must not include a port", host)
	case strings.ContainsAny(host, " \t\r\n"):
		return fmt.Errorf("host %q must not contain whitespace", host)
	}
	if msgs := validation.IsDNS1123Subdomain(host); len(msgs) > 0 {
		return fmt.Errorf("host %q: %s", host, msgs[0])
	}
	return nil
}

type tunnel interface {
	Address() string
	Close()
}

type tunnelOpener func(ctx context.Context, target kube.PortForwardTarget) (tunnel, error)

// CheckGateway polls r with sc.Eventually until the ingress gateway returns the expected
// status. When gateway.address is set, requests go directly there. Otherwise, each try
// resolves the gateway Service, target port and a Ready pod, opens a short-lived port-forward
// tunnel, sends the request, and closes the tunnel before returning. Callers wait for setup
// (sc.Wait) first.
func CheckGateway(
	ctx context.Context,
	sc *Scenario,
	r GatewayRequest,
	opts ...scenario.PollOption,
) error {
	if sc == nil {
		return errors.New("mesh: scenario is nil")
	}
	if err := r.Validate(); err != nil {
		return err
	}
	if err := sc.gateway.Validate(); err != nil {
		return err
	}
	if sc.gateway.Address != "" {
		httpClient, closeClient := newGatewayHTTPClient()
		defer closeClient()
		return sc.Eventually(ctx, r.Name(), func(ctx context.Context, try int) error {
			reqCtx, cancel := context.WithTimeout(ctx, r.MaxTime())
			defer cancel()
			return r.doHTTP(reqCtx, ctx, sc, httpClient, sc.gateway.Address, try)
		}, opts...)
	}
	if sc.clusters == nil {
		return errors.New("mesh: scenario has no clusters")
	}
	clusterName := sc.clusters.Default()
	cl, err := sc.clientFor(clusterName)
	if err != nil {
		return err
	}
	restCfg, err := sc.clusters.restConfig(clusterName)
	if err != nil {
		return err
	}
	gw := sc.gateway.WithDefaults()
	svcNS, svcName, err := splitService(gw.Service)
	if err != nil {
		return err
	}
	open := func(ctx context.Context, target kube.PortForwardTarget) (tunnel, error) {
		return kube.StartPortForward(ctx, restCfg, target)
	}
	return checkGatewayForwarded(ctx, sc, r, cl, svcNS, svcName, gw.Port, open, opts...)
}

func checkGatewayForwarded(
	ctx context.Context,
	sc *Scenario,
	r GatewayRequest,
	cl client.Client,
	svcNS, svcName string,
	svcPort int32,
	open tunnelOpener,
	opts ...scenario.PollOption,
) error {
	httpClient, closeClient := newGatewayHTTPClient()
	defer closeClient()

	return sc.Eventually(ctx, r.Name(), func(ctx context.Context, try int) error {
		tunnelCtx, tunnelCancel := context.WithCancel(ctx)
		defer tunnelCancel()

		resolveCtx, resolveCancel := context.WithTimeout(tunnelCtx, r.MaxTime())
		target, err := kube.ResolveServiceTarget(resolveCtx, cl, svcNS, svcName, svcPort)
		resolveCancel()
		if err != nil {
			reqURL := fmt.Sprintf("http://%s/%s:%d%s", svcNS, svcName, svcPort, r.path)
			r.logTry(ctx, sc, try, reqURL, 0, err)
			return fmt.Errorf("check %s: %w", r.describe(), err)
		}

		pf, err := open(tunnelCtx, target)
		if err != nil {
			reqURL := fmt.Sprintf(
				"http://%s/%s:%d%s",
				target.Namespace,
				target.Pod,
				target.TargetPort,
				r.path,
			)
			r.logTry(ctx, sc, try, reqURL, 0, err)
			return fmt.Errorf("check %s: %w", r.describe(), err)
		}
		defer pf.Close()

		// Let reqCtx time out before defer pf.Close() closes the tunnel, so a slow server
		// reports context deadline exceeded instead of EOF.
		reqCtx, reqCancel := context.WithTimeout(tunnelCtx, r.MaxTime())
		defer reqCancel()

		return r.doHTTP(reqCtx, ctx, sc, httpClient, pf.Address(), try)
	}, opts...)
}

func newGatewayHTTPClient() (*http.Client, func()) {
	tr := &http.Transport{DisableKeepAlives: true}
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, tr.CloseIdleConnections
}

func (r GatewayRequest) doHTTP(
	reqCtx, logCtx context.Context,
	sc *Scenario,
	httpClient *http.Client,
	addr string,
	try int,
) error {
	reqURL := "http://" + addr + r.path
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		r.logTry(logCtx, sc, try, reqURL, 0, err)
		return scenario.StopPolling(fmt.Errorf("check %s: %w", r.describe(), err))
	}
	req.Host = r.host

	resp, err := httpClient.Do(req)
	if err != nil {
		r.logTry(logCtx, sc, try, reqURL, 0, err)
		return fmt.Errorf("check %s: %w", r.describe(), err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	r.logTry(logCtx, sc, try, reqURL, resp.StatusCode, nil)
	if resp.StatusCode == r.status {
		return nil
	}
	return fmt.Errorf(
		"check %s: want HTTP %d, got HTTP %d",
		r.describe(),
		r.status,
		resp.StatusCode,
	)
}

func (r GatewayRequest) logTry(
	ctx context.Context,
	sc *Scenario,
	try int,
	reqURL string,
	got int,
	runErr error,
) {
	if !sc.Logger().Enabled(ctx, slog.LevelDebug) {
		return
	}
	status := "passed"
	if runErr != nil || got != r.status {
		status = "failed"
	}
	attrs := []slog.Attr{
		slog.String("task", r.Name()),
		slog.Int("try", try),
		slog.String("status", status),
		slog.String("url", reqURL),
		slog.String("host", r.host),
		slog.Int("want", r.status),
	}
	if runErr != nil {
		attrs = append(attrs, slog.Any("err", runErr))
	} else {
		attrs = append(attrs, slog.Int("got", got))
	}
	sc.Logger().LogAttrs(ctx, slog.LevelDebug, "poll try", attrs...)
}

func validateAddress(addr string) error {
	if strings.Contains(addr, "://") {
		return fmt.Errorf("gateway address %q must be host:port with no scheme", addr)
	}
	u, err := url.Parse("http://" + addr)
	if err != nil {
		return fmt.Errorf("gateway address %q must be host:port: %w", addr, err)
	}
	if u.User != nil {
		return fmt.Errorf("gateway address %q must not include user info", addr)
	}
	if u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("gateway address %q must be host:port", addr)
	}
	host, portStr, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" || u.Host != addr {
		return fmt.Errorf("gateway address %q must be host:port", addr)
	}
	if !allDigits(portStr) {
		return fmt.Errorf("gateway address %q has invalid port %q", addr, portStr)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("gateway address %q has invalid port %q", addr, portStr)
	}
	return nil
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func splitService(svc string) (ns, name string, err error) {
	ns, name, ok := strings.Cut(svc, "/")
	if !ok || ns == "" || name == "" || strings.Contains(name, "/") ||
		strings.ContainsAny(svc, " \t\r\n") {
		return "", "", fmt.Errorf("gateway service %q must be <namespace>/<name>", svc)
	}
	return ns, name, nil
}
