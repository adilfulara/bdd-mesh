// Package steps binds the Gherkin sentences of the smoke features to the mesh API.
//
// The step rule: Given and When start background work and return at once.
// Then waits for all work started so far, then runs its checks in parallel.
package steps

import (
	"log/slog"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// Initializer returns the godog scenario initializer for the given clusters, settings and
// logger. A zero timeout in cfg means the default. Each scenario logs through logger with its
// own scenario attribute. The suite builds the logger once, from cfg.Log.Level.
func Initializer(
	clusters *mesh.Clusters,
	cfg Config,
	logger *slog.Logger,
) func(*godog.ScenarioContext) {
	cfg.Timeouts = cfg.Timeouts.withDefaults()
	cfg.Gateway = cfg.Gateway.WithDefaults()
	t := cfg.Timeouts
	return func(sc *godog.ScenarioContext) {
		registerHooks(sc, clusters, cfg, logger)
		registerWorkloadSteps(sc, t)
		registerApprovalSteps(sc)
		registerResponseSteps(sc, t)
		registerGatewaySteps(sc, t)
		registerObjectSteps(sc, t)
	}
}
