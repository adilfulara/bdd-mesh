// Package example_test writes a scenario in plain Go, with no Gherkin. It runs against the
// clusters in clusters.yaml.
package example_test

import (
	"context"
	"testing"

	"github.com/adilfulara/bdd-mesh/internal/controlplane"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// Images pinned in versions.env.
const (
	httpbinImage = "docker.io/mccutchen/go-httpbin:v2.15.0"
	curlImage    = "docker.io/curlimages/curl:8.16.0"
)

func TestApprovedClientGets200(t *testing.T) {
	ctx := context.Background()

	clusters, err := mesh.LoadClusters("../../clusters.yaml")
	if err != nil {
		t.Fatal(err)
	}
	sc := mesh.NewScenario(ctx, clusters, mesh.Options{})
	t.Cleanup(func() {
		// Delete everything the scenario created, newest first.
		if err := sc.Teardown(ctx); err != nil {
			t.Error(err)
		}
		if t.Failed() {
			t.Errorf("report:\n%s", sc.Report())
		}
	})

	// The server: go-httpbin listens on 8080, behind a Service on port 8000.
	server := mesh.NewWorkload("httpbin", httpbinImage).Port(8000, 8080).In("ns-server")
	// The client: curl, kept running so that checks can exec curl in it.
	client := mesh.NewWorkload("curl", curlImage).Command("/bin/sleep", "infinity").In("ns-client")
	for _, w := range []mesh.Workload{server, client} {
		if _, err := mesh.Deploy(sc, w); err != nil {
			t.Fatal(err)
		}
	}

	// Approve the connection from the client to the server.
	if err := controlplane.Approve(sc, "curl", "httpbin"); err != nil {
		t.Fatal(err)
	}

	// Wait for setup, then expect 200 for a request from the client to the server.
	if err := sc.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mesh.Check(ctx, sc, mesh.From(client).GET(server, "/get").Expect(200)); err != nil {
		t.Fatal(err)
	}
}
