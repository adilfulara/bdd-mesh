// Package bdd runs the Gherkin features against the clusters in the clusters file:
// $MESH_CLUSTERS, or clusters.yaml at the module root. The settings come from the file in
// $MESH_CONFIG, or bdd.yaml at the module root.
package bdd

import (
	"errors"
	"flag"
	"io/fs"
	"log/slog"
	"os"
	"testing"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/internal/controlplane"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
	"github.com/adilfulara/bdd-mesh/test/bdd/steps"
)

// opts are the suite defaults. Flags after -args override them, for example
// -godog.concurrency=1 or -godog.tags=@smoke. They must be bound before go test parses the
// command line, so init binds them.
var opts = godog.Options{
	Format:      "pretty,junit:reports/junit.xml,cucumber:reports/cucumber.json",
	Concurrency: 4,
	Paths:       []string{"features"},
	Strict:      true, // undefined or pending steps fail
}

func init() { godog.BindFlags("godog.", flag.CommandLine, &opts) }

func TestFeatures(t *testing.T) {
	path := os.Getenv("MESH_CLUSTERS")
	if path == "" {
		path = "../../clusters.yaml"
	}
	clusters, err := mesh.LoadClusters(path)
	if err != nil {
		t.Fatalf("load clusters: %v", err)
	}
	// The default file is optional. A file named in MESH_CONFIG must exist.
	cfgPath, named := os.LookupEnv("MESH_CONFIG")
	if !named || cfgPath == "" {
		cfgPath, named = "../../bdd.yaml", false
	}
	cfg, err := steps.LoadConfig(cfgPath)
	if !named && errors.Is(err, fs.ErrNotExist) {
		cfg, err = steps.DefaultConfig(), nil
	}
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cfg.RunID = os.Getenv("BDD_RUN_ID")
	if err := controlplane.VerifyBaseline(t.Context(), clusters); err != nil {
		t.Fatalf("mesh baseline: %v", err)
	}
	if err := os.MkdirAll("reports", 0o755); err != nil { // godog does not create it
		t.Fatalf("create reports dir: %v", err)
	}
	opts.TestingT = t

	// One logger for the whole suite. It writes to stderr, so lines show as they happen.
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.Log.Level}))

	suite := godog.TestSuite{
		Name:                "bdd-mesh",
		ScenarioInitializer: steps.Initializer(clusters, cfg, logger),
		Options:             &opts,
	}
	if suite.Run() != 0 {
		t.Fatal("godog suite failed")
	}
}
