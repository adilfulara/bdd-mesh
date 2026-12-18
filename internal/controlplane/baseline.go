package controlplane

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/adilfulara/bdd-mesh/internal/kube"
	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// VerifyBaseline checks the five platform baseline settings on every cluster. The error
// names each failing cluster and every failed setting.
func VerifyBaseline(ctx context.Context, cs *mesh.Clusters) error {
	var errs []error
	for _, name := range cs.Names() {
		cl, err := cs.Get(name)
		if err != nil {
			errs = append(errs, fmt.Errorf("cluster %q: %w", name, err))
			continue
		}
		_, findings, err := kube.CheckBaseline(ctx, cl)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("cluster %q: %w", name, err))
		case len(findings) > 0:
			errs = append(errs, fmt.Errorf(
				"cluster %q baseline is wrong:\n  %s", name, strings.Join(findings, "\n  ")))
		}
	}
	return errors.Join(errs...)
}
