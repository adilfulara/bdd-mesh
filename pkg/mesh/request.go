package mesh

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

const (
	// DefaultCallTimeout limits one curl try, so a hung request fails and Eventually can retry it.
	DefaultCallTimeout = 5 * time.Second

	// minCallTimeout is the smallest limit curl takes as a limit: a smaller value can mean none.
	minCallTimeout = time.Millisecond

	// noResponse is what curl prints as the HTTP code when it got no response.
	noResponse = "000"
)

// Request is one HTTP request from a client workload to a server workload.
type Request struct {
	from, to Workload
	path     string
	status   int
	none     bool          // ExpectNoResponse: the request must get no response
	timeout  time.Duration // zero means DefaultCallTimeout
}

// From starts a request that the workload makes, with curl in its app container.
func From(w Workload) Request { return Request{from: w.clone()} }

// GET sets the server and the path. The request uses the server's Service port.
func (r Request) GET(to Workload, path string) Request {
	r.to, r.path = to.clone(), path
	return r
}

// Expect sets the HTTP status that makes the request pass.
func (r Request) Expect(status int) Request {
	r.status, r.none = status, false
	return r
}

// ExpectNoResponse makes the request pass only when it gets no response (HTTP 000), for
// example when the client has no route to the server.
func (r Request) ExpectNoResponse() Request {
	r.status, r.none = 0, true
	return r
}

// want is the HTTP code that makes the request pass, as curl prints it.
func (r Request) want() string {
	if r.none {
		return noResponse
	}
	return strconv.Itoa(r.status)
}

// Timeout sets the limit of one curl try. Zero means the default, 5 seconds.
func (r Request) Timeout(d time.Duration) Request {
	r.timeout = d
	return r
}

// MaxTime returns the limit of one curl try: the Timeout value, or the default.
func (r Request) MaxTime() time.Duration {
	if r.timeout == 0 {
		return DefaultCallTimeout
	}
	return r.timeout
}

// Validate reports every problem with the spec at once.
func (r Request) Validate() error {
	var errs []error
	if r.from.name == "" {
		errs = append(errs, errors.New("request has no client: start it with From"))
	}
	if r.to.name == "" {
		errs = append(errs, errors.New("request has no server: add GET"))
	} else if r.to.ServicePort() == 0 {
		errs = append(errs, fmt.Errorf("server %q has no Service port", r.to.name))
	}
	if !strings.HasPrefix(r.path, "/") {
		errs = append(errs, fmt.Errorf("path %q must start with /", r.path))
	}
	if !r.none && (r.status < 100 || r.status > 599) {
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
	return fmt.Errorf("mesh: request %s: %w", r.describe(), errors.Join(errs...))
}

// Name returns the plain check name, for example "check curl -> echo GET / wants 200".
func (r Request) Name() string {
	return fmt.Sprintf("check %s -> %s GET %s wants %s", r.from.name, r.to.name, r.path, r.want())
}

// Check finds both workloads in sc and polls the request with sc.Eventually until it passes.
// Callers wait for setup (sc.Wait) before calling Check.
func Check(
	ctx context.Context,
	sc *Scenario,
	r Request,
	opts ...scenario.PollOption,
) error {
	if sc == nil {
		return errors.New("mesh: scenario is nil")
	}
	if err := r.Validate(); err != nil {
		return err
	}
	fromRes, err := Find(sc, r.from.name)
	if err != nil {
		return err
	}
	toRes, err := Find(sc, r.to.name)
	if err != nil {
		return err
	}
	from, err := fromRes.Result(ctx)
	if err != nil {
		return err
	}
	to, err := toRes.Result(ctx)
	if err != nil {
		return err
	}
	return sc.Eventually(ctx, r.Name(), func(ctx context.Context, try int) error {
		return r.run(ctx, sc, from, to, try)
	}, opts...)
}

func (r Request) describe() string {
	return fmt.Sprintf("%s -> %s GET %s", r.from.name, r.to.name, r.path)
}

// run makes try number try with the resolved client and server workloads.
func (r Request) run(ctx context.Context, sc *Scenario, from, to Workload, try int) error {
	res, err := sc.execIn(ctx, from, r.curlCommand(sc.Namespace(to.ns), to))
	if curlMissing(res, err) {
		r.logTry(ctx, sc, try, to, "", res, err)
		return scenario.StopPolling(fmt.Errorf(
			"check %s: the client %q has no curl: use an image with curl, such as the curl preset",
			r.describe(), from.name,
		))
	}
	if err != nil {
		r.logTry(ctx, sc, try, to, "", kube.ExecResult{}, err)
		return fmt.Errorf("check %s: %w", r.describe(), err)
	}
	code := strings.TrimSpace(res.Stdout)
	if code == "" {
		code = noResponse
	}
	r.logTry(ctx, sc, try, to, code, res, nil)
	if code == r.want() {
		return nil
	}
	return r.failure(code, res)
}

// curlMissing reports whether the client container could not start curl. Runtimes report it
// in two ways: an exec error ("executable file not found" from runc, "executable file `curl`
// not found" from crun), or exit code 126 or 127 with no output. curl itself never exits with
// 126 or 127, so those codes cannot hide a real "no response".
func curlMissing(res kube.ExecResult, err error) bool {
	if err != nil {
		msg := err.Error()
		return strings.Contains(msg, "executable file") && strings.Contains(msg, "not found")
	}
	return (res.ExitCode == 126 || res.ExitCode == 127) && strings.TrimSpace(res.Stdout) == ""
}

// logTry logs one try of the check at DEBUG: the request and its result. It builds the
// attributes only when DEBUG is on. got is empty when curl did not run: then runErr says why.
// A wrong status logs the curl exit code and stderr, because want and got already say what
// differed.
func (r Request) logTry(
	ctx context.Context,
	sc *Scenario,
	try int,
	to Workload,
	got string,
	res kube.ExecResult,
	runErr error,
) {
	if !sc.Logger().Enabled(ctx, slog.LevelDebug) {
		return
	}
	attrs := []slog.Attr{slog.String("task", r.Name()), slog.Int("try", try)}
	status := "passed"
	if runErr != nil || got != r.want() {
		status = "failed"
	}
	attrs = append(attrs,
		slog.String("status", status),
		slog.String("url", requestURL(sc.Namespace(to.ns), to, r.path)),
		slog.String("want", r.want()))
	switch {
	case runErr != nil:
		attrs = append(attrs, slog.Any("err", runErr))
	case status == "failed":
		attrs = append(attrs, slog.String("got", got), slog.Int("exit", res.ExitCode))
		if stderr := strings.TrimSpace(res.Stderr); stderr != "" {
			attrs = append(attrs, slog.String("stderr", stderr))
		}
	default:
		attrs = append(attrs, slog.String("got", got))
	}
	sc.Logger().LogAttrs(ctx, slog.LevelDebug, "poll try", attrs...)
}

// failure says what the request got, so one line is enough to tell a 403 from "no route".
func (r Request) failure(code string, res kube.ExecResult) error {
	msg := fmt.Sprintf(
		"check %s: want HTTP %s, got HTTP %s (curl exit %d)",
		r.describe(),
		r.want(),
		code,
		res.ExitCode,
	)
	if stderr := strings.TrimSpace(res.Stderr); stderr != "" {
		msg += ": " + stderr
	}
	return errors.New(msg)
}

// curlCommand prints only the HTTP code. It shows curl errors on stderr and
// never follows redirects, so the code is the one the server gave.
func (r Request) curlCommand(serverNS string, to Workload) []string {
	return []string{
		"curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}",
		"--max-time", strconv.FormatFloat(r.MaxTime().Seconds(), 'f', -1, 64),
		requestURL(serverNS, to, r.path),
	}
}

// requestURL is the in-mesh address of the server's Service.
func requestURL(serverNS string, to Workload, path string) string {
	return fmt.Sprintf(
		"http://%s.%s.svc.cluster.local:%d%s",
		to.name,
		serverNS,
		to.servicePort,
		path,
	)
}
