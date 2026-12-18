package mesh

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

// update rewrites the golden files: go test ./pkg/mesh -run LogLevels -update
var update = flag.Bool("update", false, "rewrite the golden log files")

var (
	timeAttr = regexp.MustCompile(`^time=\S+ `)
	tookAttr = regexp.MustCompile(`took=\S+`)
)

// levelsRun is one scenario on a fake cluster, with the log it wrote.
type levelsRun struct {
	log    string
	checks int
}

// runLevelsScenario deploys two workloads that share a namespace and one in another
// namespace, then runs a passing check and a failing check. It tears down, and returns the
// log with the volatile parts (time, duration, scenario suffix) replaced and the lines sorted,
// so the parallel work gives the same text on every run.
func runLevelsScenario(t *testing.T, level slog.Level) levelsRun {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: level}))
	curlA := CurlClient("curl-a").In("ns-client")
	curlB := CurlClient("curl-b").In("ns-client")
	echo := EchoServer("echo").In("ns-server")
	sc := execScenario(
		t, logger, replyWith(kube.ExecResult{Stdout: "200"}, nil), "cluster-1", curlA, curlB, echo,
	)
	for _, w := range []Workload{curlA, curlB, echo} {
		if _, err := Deploy(sc, w); err != nil {
			t.Fatal(err)
		}
	}
	if err := sc.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Every is longer than Within, so the failing check makes exactly one try.
	poll := []scenario.PollOption{scenario.Every(time.Hour), scenario.Within(50 * time.Millisecond)}
	err := scenario.Parallel(
		t.Context(),
		func(ctx context.Context) error {
			return Check(ctx, sc, From(curlA).GET(echo, "/get").Expect(200), poll...)
		},
		func(ctx context.Context) error {
			return Check(ctx, sc, From(curlB).GET(echo, "/get").Expect(403), poll...)
		},
	)
	if err == nil {
		t.Fatal("the failing check passed")
	}
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}

	var lines []string
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		line = timeAttr.ReplaceAllString(line, "")
		line = tookAttr.ReplaceAllString(line, "took=X")
		lines = append(lines, strings.ReplaceAll(line, sc.Suffix(), "SFX"))
	}
	slices.Sort(lines)
	return levelsRun{log: strings.Join(lines, "\n") + "\n", checks: 2}
}

// golden compares got with testdata/name, or rewrites the file with -update.
func golden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run with -update to create it)", err)
	}
	if string(want) != got {
		t.Errorf(
			"%s differs (run with -update after you check the change):\n--- got\n%s--- want\n%s",
			name,
			got,
			want,
		)
	}
}

func TestLogLevelsInfoGolden(t *testing.T) {
	run := runLevelsScenario(t, slog.LevelInfo)
	golden(t, "log_info.golden", run.log)
}

func TestLogLevelsDebugGolden(t *testing.T) {
	run := runLevelsScenario(t, slog.LevelDebug)
	golden(t, "log_debug.golden", run.log)
}

func TestLogLevelsRules(t *testing.T) {
	debug := runLevelsScenario(t, slog.LevelDebug)
	info := runLevelsScenario(t, slog.LevelInfo)

	seen := map[string]bool{}
	for line := range strings.SplitSeq(strings.TrimSpace(debug.log), "\n") {
		if seen[line] {
			t.Errorf("DEBUG logs the same line twice: %s", line)
		}
		seen[line] = true
		if !strings.Contains(line, "scenario=SFX") {
			t.Errorf("DEBUG line has no scenario key: %s", line)
		}
	}

	infoLines := strings.Split(strings.TrimSpace(info.log), "\n")
	if got, most := len(infoLines), info.checks; got > most {
		t.Errorf("INFO has %d lines, want at most %d (one per check; the suite adds 2)\n%s",
			got, most, info.log)
	}
	for _, level := range []string{"level=DEBUG", "msg=\"task ended\"", "msg=\"poll try\""} {
		if strings.Contains(info.log, level) {
			t.Errorf("INFO shows %s: %s", level, info.log)
		}
	}

	for line := range strings.SplitSeq(strings.TrimSpace(debug.log), "\n") {
		if !strings.Contains(line, `msg="poll try"`) {
			continue
		}
		if strings.Contains(line, " wait=") {
			t.Errorf("a poll try line has wait, which is the same on every try: %s", line)
		}
		if strings.Contains(line, " got=") && strings.Contains(line, " err=") {
			t.Errorf("a poll try line has got and err, which say the same thing: %s", line)
		}
	}

	if n := strings.Count(debug.log, "level=ERROR"); n != 1 {
		t.Errorf("%d ERROR lines for one failed check, want 1\n%s", n, debug.log)
	}
	if !strings.Contains(debug.log, `level=ERROR msg="check failed"`) ||
		strings.Contains(debug.log, `msg="task failed"`) {
		t.Errorf(
			"a failed check must log one \"check failed\" and no \"task failed\":\n%s",
			debug.log,
		)
	}
}

func TestFailedSetupTaskLogsOneErrorLine(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	sc := NewScenario(
		t.Context(),
		&Clusters{},
		Options{Scenario: scenario.Options{Timeout: time.Minute, Logger: logger}},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.Background()) })
	if err := sc.Go("deploy echo", func(context.Context) error {
		return errors.New("boom")
	}); err != nil {
		t.Fatal(err)
	}
	if err := sc.Wait(t.Context()); err == nil {
		t.Fatal("want a failure")
	}
	if n := strings.Count(buf.String(), "level=ERROR"); n != 1 ||
		!strings.Contains(buf.String(), `msg="task failed"`) {
		t.Errorf("want one \"task failed\" ERROR line, got:\n%s", buf.String())
	}
}

func TestCheckLogsItsResultOnce(t *testing.T) {
	curl, echo := requestWorkloads()
	cases := map[string]struct {
		stdout string
		want   []string
		absent string
	}{
		"pass": {"200", []string{"level=INFO", `msg="check passed"`, "tries=1"}, "level=ERROR"},
		"fail": {
			"403",
			[]string{"level=ERROR", `msg="check failed"`, "tries=1"},
			`msg="task failed"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(
				slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}),
			)
			fx := replyWith(kube.ExecResult{Stdout: tc.stdout}, nil)
			sc := execScenario(t, logger, fx, "cluster-1", curl, echo)
			deployAll(t, sc, curl, echo)
			_ = Check(
				t.Context(), sc, From(curl).GET(echo, "/get").Expect(200),
				scenario.Every(time.Hour), scenario.Within(20*time.Millisecond),
			)
			log := buf.String()
			for _, want := range tc.want {
				if !strings.Contains(log, want) {
					t.Errorf("log lacks %q:\n%s", want, log)
				}
			}
			if strings.Contains(log, tc.absent) {
				t.Errorf("log has %q:\n%s", tc.absent, log)
			}
			if n := strings.Count(log, "\n"); n != 1 {
				t.Errorf("%d lines, want 1:\n%s", n, log)
			}
		})
	}
}

func TestSharedNamespaceRunsOneCleanup(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	a := CurlClient("curl-a").In("ns-shared")
	b := CurlClient("curl-b").In("ns-shared")
	sc := execScenario(t, logger, replyWith(kube.ExecResult{}, nil), "cluster-1", a, b)
	deployAll(t, sc, a, b)
	if err := sc.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), `msg="cleanup ran"`); n != 1 {
		t.Errorf("%d cleanup ran lines, want 1:\n%s", n, buf.String())
	}
}

func TestOnePollTryLinePerTry(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	curl, echo := requestWorkloads()
	fx := &fakeExec{reply: func(call int) (kube.ExecResult, error) {
		if call < 3 {
			return kube.ExecResult{Stdout: "403"}, nil
		}
		return kube.ExecResult{Stdout: "200"}, nil
	}}
	sc := execScenario(t, logger, fx, "cluster-1", curl, echo)
	deployAll(t, sc, curl, echo)
	err := Check(
		t.Context(), sc, From(curl).GET(echo, "/get").Expect(200),
		scenario.Every(time.Millisecond), scenario.Within(10*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	log := buf.String()
	if n := strings.Count(log, `msg="poll try"`); n != 3 {
		t.Errorf("%d poll try lines for 3 tries, want 3:\n%s", n, log)
	}
	if strings.Contains(log, "curl request") {
		t.Errorf("the old curl request line is back:\n%s", log)
	}
	for _, want := range []string{
		"try=1", "try=2", "try=3", "want=200", "got=403", "exit=0", "got=200", "status=passed",
		"url=http://echo.", `msg="check passed"`, "tries=3",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q:\n%s", want, log)
		}
	}
}
