package steps

import (
	"context"

	"github.com/cucumber/godog"

	"github.com/adilfulara/bdd-mesh/internal/controlplane"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func registerApprovalSteps(sc *godog.ScenarioContext) {
	sc.Given(`^"([^"]*)" is approved to call "([^"]*)"$`, approve)
}

// approve starts the approval work for clientName -> serverName and returns at once.
func approve(ctx context.Context, clientName, serverName string) (context.Context, error) {
	msc := mesh.ScenarioFrom(ctx)
	if err := controlplane.Approve(msc, clientName, serverName); err != nil {
		return ctx, err
	}
	msc.Logger().Debug("approval registered", "from", clientName, "to", serverName)
	return ctx, nil
}
