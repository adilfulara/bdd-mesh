package steps

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func TestGatewayResponsesValidationBeforeWait(t *testing.T) {
	sc := mesh.NewScenario(
		t.Context(),
		nil,
		mesh.Options{Scenario: scenario.Options{Timeout: time.Minute}},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })

	// Start blocking setup work: invalid tables must fail before Wait blocks on it.
	if err := sc.Go("slow-setup", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	ctx := mesh.WithScenario(t.Context(), sc)

	cases := map[string]struct {
		tbl  *godog.Table
		want string
	}{
		"empty table": {
			makeTable(t, []string{"host", "path", "status"}),
			"at least one row",
		},
		"missing host column": {
			makeTable(t, []string{"path", "status"}, []string{"/get", "200"}),
			`no "host" column`,
		},
		"missing path column": {
			makeTable(t, []string{"host", "status"}, []string{"echo.example.com", "200"}),
			`no "path" column`,
		},
		"missing status column": {
			makeTable(t, []string{"host", "path"}, []string{"echo.example.com", "/get"}),
			`no "status" column`,
		},
		"unknown column": {
			makeTable(
				t,
				[]string{"host", "path", "status", "cluster"},
				[]string{"echo.example.com", "/get", "200", "cluster-1"},
			),
			`unknown column "cluster"`,
		},
		"non-numeric status": {
			makeTable(
				t,
				[]string{"host", "path", "status"},
				[]string{"echo.example.com", "/get", "ok"},
			),
			`status "ok"`,
		},
		"status below 100": {
			makeTable(
				t,
				[]string{"host", "path", "status"},
				[]string{"echo.example.com", "/get", "000"},
			),
			"not an HTTP status",
		},
		"status above 599": {
			makeTable(
				t,
				[]string{"host", "path", "status"},
				[]string{"echo.example.com", "/get", "600"},
			),
			"not an HTTP status",
		},
		"empty host": {
			makeTable(t, []string{"host", "path", "status"}, []string{"", "/get", "200"}),
			"host is required",
		},
		"host with scheme": {
			makeTable(
				t,
				[]string{"host", "path", "status"},
				[]string{"http://echo.example.com", "/get", "200"},
			),
			"scheme",
		},
		"host with port": {
			makeTable(
				t,
				[]string{"host", "path", "status"},
				[]string{"echo.example.com:80", "/get", "200"},
			),
			"port",
		},
		"host with path": {
			makeTable(
				t,
				[]string{"host", "path", "status"},
				[]string{"echo.example.com/get", "/get", "200"},
			),
			"path",
		},
		"path without slash": {
			makeTable(
				t,
				[]string{"host", "path", "status"},
				[]string{"echo.example.com", "get", "200"},
			),
			"must start with /",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := gatewayResponsesEventually(ctx, tc.tbl, DefaultConfig().Timeouts)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestGatewayResponsesEventuallyPassesAgainstServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "echo.example.com" && r.URL.Path == "/get" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	sc := mesh.NewScenario(
		t.Context(),
		nil,
		mesh.Options{
			Scenario: scenario.Options{Timeout: time.Minute},
			Gateway:  mesh.GatewayConfig{Address: srv.Listener.Addr().String()},
		},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.WithoutCancel(t.Context())) })

	tbl := makeTable(
		t,
		[]string{"host", "path", "status"},
		[]string{"echo.example.com", "/get", "200"},
		[]string{"other.example.com", "/get", "404"},
	)
	timeouts := Timeouts{
		Check:      time.Second,
		CheckEvery: time.Millisecond,
		Call:       time.Second,
	}
	if _, err := gatewayResponsesEventually(
		mesh.WithScenario(t.Context(), sc), tbl, timeouts,
	); err != nil {
		t.Fatalf("gatewayResponsesEventually: %v", err)
	}
}
