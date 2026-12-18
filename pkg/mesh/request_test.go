package mesh

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

func requestWorkloads() (Workload, Workload) {
	return CurlClient("curl").In("ns-client"), EchoServer("echo").In("ns-server")
}

// execCall is one call that fakeExec saw.
type execCall struct {
	ns, pod, container string
	cmd                []string
}

// fakeExec is a podExecer that records its calls. reply gets the number of the call, from 1.
type fakeExec struct {
	mu    sync.Mutex
	calls []execCall
	reply func(call int) (kube.ExecResult, error)
}

// replyWith returns a fakeExec that gives the same answer on every call.
func replyWith(res kube.ExecResult, err error) *fakeExec {
	return &fakeExec{reply: func(int) (kube.ExecResult, error) { return res, err }}
}

func (f *fakeExec) Exec(
	_ context.Context,
	ns, pod, container string,
	cmd []string,
) (kube.ExecResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, execCall{ns, pod, container, cmd})
	return f.reply(len(f.calls))
}

// count returns how many calls the fake saw.
func (f *fakeExec) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// last returns the latest call. Call it only after Check returns.
func (f *fakeExec) last() execCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[len(f.calls)-1]
}

// execScenario builds a scenario on one fake cluster whose exec client is fx. Each workload
// in ws gets one Ready pod, so Deploy and exec take the real kube.ReadyPod path.
func execScenario(
	t *testing.T,
	logger *slog.Logger,
	fx *fakeExec,
	cluster string,
	ws ...Workload,
) *Scenario {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatalf("newScheme: %v", err)
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	cs, err := NewClusters(cluster, map[string]client.Client{cluster: cl})
	if err != nil {
		t.Fatalf("NewClusters: %v", err)
	}
	cs.byKey[cluster].exec = fx
	sc := NewScenario(
		t.Context(),
		cs,
		Options{Scenario: scenario.Options{Timeout: time.Minute, Logger: logger}},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	for _, w := range ws {
		if err := cl.Create(t.Context(), readyPodObj(sc, w, w.name+"-1")); err != nil {
			t.Fatal(err)
		}
	}
	return sc
}

func deployAll(t *testing.T, sc *Scenario, ws ...Workload) {
	t.Helper()
	for _, w := range ws {
		if _, err := Deploy(sc, w); err != nil {
			t.Fatal(err)
		}
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestRequestBuildersReturnCopies(t *testing.T) {
	curl, echo := requestWorkloads()
	base := From(curl)
	withGet := base.GET(echo, "/get")
	withStatus := withGet.Expect(200)
	if base.path != "" || base.to.name != "" || base.status != 0 {
		t.Errorf("builder changed the base: %+v", base)
	}
	if withGet.status != 0 {
		t.Errorf("builder changed the middle copy: %+v", withGet)
	}
	if withStatus.path != "/get" || withStatus.status != 200 || withStatus.to.name != "echo" {
		t.Errorf("builder lost a change: %+v", withStatus)
	}
}

func TestRequestName(t *testing.T) {
	curl, echo := requestWorkloads()
	req := From(curl).GET(echo, "/get").Expect(403)
	if got, want := req.Name(), "check curl -> echo GET /get wants 403"; got != want {
		t.Errorf("Name = %q, want %q", got, want)
	}
}

func TestRequestValidate(t *testing.T) {
	curl, echo := requestWorkloads()
	noService := CurlClient("other").In("ns-client")
	cases := map[string]struct {
		req  Request
		want string
	}{
		"no client":  {Request{}.GET(echo, "/get").Expect(200), "no client"},
		"no server":  {From(curl).Expect(200), "no server"},
		"no service": {From(curl).GET(noService, "/").Expect(200), "no Service port"},
		"bad path":   {From(curl).GET(echo, "get").Expect(200), "must start with /"},
		"no status":  {From(curl).GET(echo, "/get"), "add Expect"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := tc.req.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate = %v, want %q", err, tc.want)
			}
			sc := NewScenario(
				t.Context(),
				&Clusters{},
				Options{Scenario: scenario.Options{Timeout: time.Minute}},
			)
			t.Cleanup(func() { _ = sc.Teardown(context.Background()) })
			if err := Check(t.Context(), sc, tc.req); err == nil {
				t.Error("Check accepted an invalid request")
			}
		})
	}
}

func TestRequestURLAndCommand(t *testing.T) {
	curl, echo := requestWorkloads()
	req := From(curl).GET(echo, "/status/200?x=1").Expect(200)
	want := []string{
		"curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "5",
		"http://echo.ns-server-a1b2.svc.cluster.local:8000/status/200?x=1",
	}
	if got := req.curlCommand("ns-server-a1b2", echo); !slices.Equal(got, want) {
		t.Errorf("command = %q, want %q", got, want)
	}
}

func TestRequestPassesOnExpectedStatus(t *testing.T) {
	curl, echo := requestWorkloads()
	fx := replyWith(kube.ExecResult{Stdout: "200"}, nil)
	sc := execScenario(t, nil, fx, "cluster-1", curl, echo)
	deployAll(t, sc, curl, echo)
	err := Check(
		t.Context(), sc, From(curl).GET(echo, "/get").Expect(200),
		scenario.Every(time.Millisecond), scenario.Within(time.Second),
	)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	url := "http://echo." + sc.Namespace("ns-server") + ".svc.cluster.local:8000/get"
	got := fx.last()
	want := execCall{ns: sc.Namespace("ns-client"), pod: "curl-1", container: "curl"}
	if got.ns != want.ns || got.pod != want.pod || got.container != want.container ||
		got.cmd[len(got.cmd)-1] != url {
		t.Errorf("exec saw %+v, want %+v and URL %s", got, want, url)
	}
}

func TestRequestUsesDeployedWorkloads(t *testing.T) {
	curl, echo := requestWorkloads()
	scheme, err := newScheme()
	if err != nil {
		t.Fatalf("newScheme: %v", err)
	}
	west := fake.NewClientBuilder().WithScheme(scheme).Build()
	east := fake.NewClientBuilder().WithScheme(scheme).Build()
	cs, err := NewClusters("west", map[string]client.Client{"west": west, "east": east})
	if err != nil {
		t.Fatalf("NewClusters: %v", err)
	}
	fx := replyWith(kube.ExecResult{Stdout: "403"}, nil)
	cs.byKey["east"].exec = fx // west has no exec client, so a run there fails
	sc := NewScenario(t.Context(), cs, Options{Scenario: scenario.Options{Timeout: time.Minute}})
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })
	if err := east.Create(t.Context(), readyPodObj(sc, curl, "curl-1")); err != nil {
		t.Fatal(err)
	}
	if err := west.Create(t.Context(), readyPodObj(sc, echo, "echo-1")); err != nil {
		t.Fatal(err)
	}
	deployAll(t, sc, curl.On("east"), echo)

	// The request names curl with no cluster. Find returns the deployed copy on east.
	err = Check(
		t.Context(), sc, From(curl).GET(echo, "/get").Expect(403),
		scenario.Every(time.Millisecond), scenario.Within(time.Second),
	)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if n := fx.count(); n != 1 {
		t.Errorf("exec on east ran %d times, want 1", n)
	}
}

func TestRequestFailureText(t *testing.T) {
	curl, echo := requestWorkloads()
	cases := map[string]struct {
		res     kube.ExecResult
		execErr error
		want    []string
	}{
		"wrong code": {
			res: kube.ExecResult{Stdout: "403\n"},
			want: []string{
				"check curl -> echo GET /get",
				"want HTTP 200",
				"got HTTP 403",
				"curl exit 0",
			},
		},
		"no route": {
			res: kube.ExecResult{Stdout: "000", ExitCode: 56, Stderr: "curl: (56) Recv failure\n"},
			want: []string{
				"want HTTP 200",
				"got HTTP 000",
				"curl exit 56",
				"curl: (56) Recv failure",
			},
		},
		"empty output": {
			res:  kube.ExecResult{ExitCode: 28, Stderr: "curl: (28) timed out"},
			want: []string{"got HTTP 000", "curl exit 28", "timed out"},
		},
		"exec error": {
			execErr: errors.New("no ready pod for workload curl"),
			want:    []string{"check curl -> echo GET /get", "no ready pod for workload curl"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			sc := execScenario(t, nil, replyWith(tc.res, tc.execErr), "cluster-1", curl, echo)
			deployAll(t, sc, curl, echo)
			err := Check(
				t.Context(), sc, From(curl).GET(echo, "/get").Expect(200),
				scenario.Every(time.Hour), scenario.Within(20*time.Millisecond),
			)
			if err == nil {
				t.Fatal("Check passed, want a failure")
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q lacks %q", err, w)
				}
			}
			if tc.execErr != nil && !errors.Is(err, tc.execErr) {
				t.Errorf("error %q does not wrap the exec error", err)
			}
			if strings.HasSuffix(err.Error(), "\n") {
				t.Errorf("error ends with a newline: %q", err)
			}
		})
	}
}

func TestCheckRetriesRequest(t *testing.T) {
	curl, echo := requestWorkloads()
	fx := &fakeExec{reply: func(call int) (kube.ExecResult, error) {
		if call < 3 {
			return kube.ExecResult{Stdout: "000", ExitCode: 56}, nil
		}
		return kube.ExecResult{Stdout: "200"}, nil
	}}
	sc := execScenario(t, nil, fx, "cluster-1", curl, echo)
	deployAll(t, sc, curl, echo)
	err := Check(
		t.Context(), sc, From(curl).GET(echo, "/get").Expect(200),
		scenario.Every(time.Millisecond), scenario.Within(10*time.Second),
	)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if n := fx.count(); n != 3 {
		t.Errorf("tries = %d, want 3", n)
	}
}

func TestCheckStopsWhenClientHasNoCurl(t *testing.T) {
	for name, reply := range map[string]*fakeExec{
		"runc error": replyWith(kube.ExecResult{}, errors.New(
			`OCI runtime exec failed: exec: "curl": executable file not found in $PATH`,
		)),
		"crun error": replyWith(kube.ExecResult{}, errors.New(
			"executable file `curl` not found in $PATH: No such file or directory",
		)),
		"exit 127": replyWith(kube.ExecResult{ExitCode: 127, Stderr: "curl: not found"}, nil),
	} {
		t.Run(name, func(t *testing.T) {
			curl, echo := requestWorkloads()
			sc := execScenario(t, nil, reply, "cluster-1", curl, echo)
			deployAll(t, sc, curl, echo)
			// ExpectNoResponse must not pass when curl never ran.
			err := Check(
				t.Context(), sc, From(curl).GET(echo, "/get").ExpectNoResponse(),
				scenario.Every(time.Millisecond), scenario.Within(10*time.Second),
			)
			if err == nil || !strings.Contains(err.Error(), `the client "curl" has no curl`) {
				t.Fatalf("Check: got %v, want the no-curl error", err)
			}
			if n := reply.count(); n != 1 {
				t.Errorf("tries = %d, want 1", n)
			}
		})
	}
}

func TestRequestExpectNoResponse(t *testing.T) {
	curl, echo := requestWorkloads()
	req := From(curl).GET(echo, "/get").ExpectNoResponse()
	if err := req.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got, want := req.Name(), "check curl -> echo GET /get wants 000"; got != want {
		t.Errorf("Name = %q, want %q", got, want)
	}
	tests := []struct {
		name    string
		res     kube.ExecResult
		wantErr string
	}{
		{"000 passes", kube.ExecResult{Stdout: "000", ExitCode: 56}, ""},
		{"empty output passes", kube.ExecResult{ExitCode: 6}, ""},
		{"a response fails", kube.ExecResult{Stdout: "200"}, "want HTTP 000, got HTTP 200"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sc := execScenario(t, nil, replyWith(tc.res, nil), "cluster-1", curl, echo)
			deployAll(t, sc, curl, echo)
			err := Check(
				t.Context(), sc, req,
				scenario.Every(time.Hour), scenario.Within(20*time.Millisecond),
			)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("Check: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("Check error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}
