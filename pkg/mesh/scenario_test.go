package mesh

import (
	"context"
	"testing"
	"time"

	"github.com/adilfulara/bdd-mesh/internal/scenario"
)

func TestScenarioContextRoundTripAndRunID(t *testing.T) {
	gw := GatewayConfig{Address: "127.0.0.1:8080"}
	sc := NewScenario(
		t.Context(),
		&Clusters{},
		Options{Scenario: scenario.Options{Timeout: time.Minute}, RunID: "run-7", Gateway: gw},
	)
	t.Cleanup(func() { _ = sc.Teardown(context.Background()) })
	if ScenarioFrom(t.Context()) != nil {
		t.Fatal("want nil when absent")
	}
	if got := ScenarioFrom(WithScenario(t.Context(), sc)); got != sc {
		t.Fatal("scenario lost in context")
	}
	if got := sc.RunID(); got != "run-7" {
		t.Fatalf("RunID = %q, want run-7", got)
	}
	if got := sc.GatewayConfig(); got != gw {
		t.Fatalf("GatewayConfig = %+v, want %+v", got, gw)
	}
}
