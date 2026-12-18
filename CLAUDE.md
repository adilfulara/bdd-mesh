# Agent Instructions for BDD Mesh

BDD smoke tests in Go (godog + Gherkin) for a zero-trust Istio mesh: an approved client gets
200, an unapproved client gets 403. `README.md` is the design and the user guide. If the code
changes the public API, update the README in the same change.

## Core rules

1. **Pinned versions.** Every tool, image and Go module is pinned in `versions.env` and
   `go.mod`. Never use `latest`. Do not bump a pin without an explicit instruction.
2. **No custom DSL.** Gherkin is the only test language. Do not invent another one.
3. **Small composable Go.** Specs are value types with chainable methods. Each type has one
   job. Two packages share the vocabulary. `scenario` is generic: `Scenario`, `Go`,
   `GoOnce`, `Find`, `Task.Result`, `Wait`, `Eventually`, `Parallel`, `Cleanup`, `Teardown`,
   `StopAndKeep`, and `Report`. `mesh` is the domain: `Clusters`, `Scenario` (the mesh state,
   which embeds `*scenario.Scenario` and carries `RunID`, `GatewayConfig`, variables and namespace revisions; build it with
   `mesh.Options`), specs (`Workload`, `Request`, `GatewayRequest` via `Gateway()`,
   `ObjectSpec` via `Object`: values only), and actions (free functions such as
   `Deploy(sc, w)`, `ValidateWorkloads`, `EnsureNamespace`, `Find`, `Check(ctx, sc, req)`,
   `CheckGateway(ctx, sc, req)`, `CreateObject`, `ValidateObject`, `CheckObject` and `CheckObjectGone`,
   in the file of their spec). Whatever creates a resource registers its cleanup with
   `sc.Cleanup`. The scenario only triggers `Teardown` or `StopAndKeep`. Control-plane actions
   (`Approve`, `Expose`, `VerifyBaseline`) live in
   `internal/controlplane`, not in `pkg/mesh`.
4. **Multi-cluster ready.** The lab runs one cluster. No code may assume one cluster.
5. **Concurrency safety.** Follow "Rules for the Kubernetes client" in the design. Run
   `go test -race`.
6. **Plain English.** Docs and comments use short sentences and active voice.
7. **Idiomatic logging.** Log with `log/slog`. The suite builds one stdlib text handler in
   `test/bdd/bdd_test.go`. Inject a `*slog.Logger`; a nil logger means no output. Never use
   `slog.SetDefault`, the global `slog.Info`, `godog.Logf` or `t.Logf`, and keep the logger out
   of `context.Context`.
8. **Layout by type.** Methods live in the file that declares their receiver type. `internal/layout` enforces it.
9. **Scenario package boundary.** `internal/scenario/` imports only the standard library and `internal/scenario/...`.
   `internal/scenario/boundary_test.go` enforces it.
10. **Log output is reviewed as output.** A PR that changes log lines shows real `make bdd`
    output at INFO, at DEBUG and for one failing check, and updates the golden files
    (`pkg/mesh/testdata/`, `go test ./pkg/mesh -run LogLevels -update`).

## Layout

| Path | Role |
|---|---|
| `Makefile` | Cluster and Istio lifecycle, `check`, `sweep`, test runs (`RUN_ID=`, `FEATURE=`, `CLUSTERS=`, `CONFIG=`) |
| `bdd.yaml` | Optional timeouts, `log.level`, gateway and `vars` (per-environment values used as `$name`) for `make bdd` (`CONFIG=`). Loaded by `test/bdd/steps/config.go`, which holds the defaults |
| `cmd/sweep/` | CLI that lists or deletes left-over scenario namespaces (and allowlisted cluster-scoped objects) across clusters (`make sweep`) |
| `kind/`, `istio/` | Cluster config, Istio values, mesh baseline |
| `manifests/` | Hand-applied YAML for the `make demo-*` targets |
| `manifests/rbac/` | Least-privilege ClusterRoles (`bdd-mesh-verify`, `bdd-mesh-deploy`, `bdd-mesh-lab`, `bdd-mesh-sweep`) and RBAC README |
| `internal/scenario/` | Support code for one scenario: named background work, checks, cleanup and the report. Imports only the standard library and `internal/scenario/...` |
| `internal/scenario/internal/retry/` | The poll loop behind `Eventually` |
| `pkg/mesh/` | The mesh domain on top of `scenario`: clusters, workloads, requests, actions. Only the public data-plane API lives here |
| `internal/controlplane/` | Demo stand-in for the control plane under test: `Approve`, `Expose`, `VerifyBaseline`. The framework does not expose it |
| `internal/kube/` | Kubernetes calls: exec, port-forward, ready pod, upsert, readiness, baseline, trust domain, namespaces |
| `internal/objects/` | Pure builders for the Kubernetes and Istio objects |
| `test/bdd/` | godog suite, features, steps, `reports/` (git-ignored) |
| `doc/` | Public notes and observations |
