# RBAC roles for bdd-mesh

## Do I need these roles?

Usually you do not. On your own kind cluster you are `cluster-admin`, so skip this folder.
The suite never reads these roles and does not need them to run.

You need them when CI runs the suite on a shared cluster. CI logs in as a ServiceAccount, and
that account needs permissions. These roles give it only what the suite uses, so nobody has to
give it `cluster-admin`.

## Which role do I pick?

- To run checks only, against apps that already exist: `verify`.
- To deploy test apps and run the scenarios: `deploy`.
- To run the Istio policy scenarios (lab clusters only): `deploy` and `lab`.
- For the cleanup job (`make sweep`): `sweep`.

Apply the role, then bind it to the CI ServiceAccount:

```zsh
kubectl apply -f manifests/rbac/deploy.yaml
kubectl create clusterrolebinding bdd-mesh-ci-deploy \
  --clusterrole=bdd-mesh-deploy \
  --serviceaccount=ci-runners:bdd-mesh-ci
```

Each ClusterRole lists the code calls behind its rules in comments at the top of the file.

## Roles

| File | ClusterRole | When to use it |
|---|---|---|
| `verify.yaml` | `bdd-mesh-verify` | Read-only verification runs (`make check`, `make cluster-ready`, request, gateway, and object checks). |
| `deploy.yaml` | `bdd-mesh-deploy` | Data-plane BDD runs on shared clusters. Deploys workloads, creates objects, runs checks, and deletes scenario namespaces. |
| `lab.yaml` | `bdd-mesh-lab` | Extra Istio write rules for `internal/controlplane` (`Approve` and `Expose`). Bind this role only on lab clusters (`lab: true` in `clusters.yaml`), alongside `bdd-mesh-deploy`. |
| `sweep.yaml` | `bdd-mesh-sweep` | Clean up left-over scenario namespaces with `make sweep` (`cmd/sweep`). |

If scenarios use `CreateObject` for other resource kinds, add a small extra ClusterRole for those API groups and resources.
If `make sweep` uses `-extra-resources`, add `get`, `list`, and `delete` for those cluster-scoped resources too.

## Blast radius and safety rules

CAUTION: These ClusterRoles grant cluster-wide access.
Kubernetes RBAC cannot limit rules by label, so a subject with `bdd-mesh-deploy` or `bdd-mesh-sweep` can create or delete namespaces across the cluster.

Obey these rules on shared clusters:

1. Bind these roles only to a dedicated CI ServiceAccount, not to human users or broad groups.
2. Do not bind `bdd-mesh-lab` on a shared cluster that runs a real control plane.
3. Pass a unique `RUN_ID` on every suite run, for example `make bdd RUN_ID=ci-42`.
4. If you sweep by age, set `OLDER_THAN` to at least twice the longest suite run, so `make sweep` never deletes an active run.

## Example ClusterRoleBinding

Create a ServiceAccount for CI and bind only the roles that the job needs:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: bdd-mesh-ci
  namespace: ci-runners
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: bdd-mesh-ci-deploy
subjects:
  - kind: ServiceAccount
    name: bdd-mesh-ci
    namespace: ci-runners
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: bdd-mesh-deploy
```

To let a separate cleanup job run `make sweep`, bind `bdd-mesh-sweep` to that job's ServiceAccount.
On a lab cluster, also bind `bdd-mesh-lab` to the test ServiceAccount.
