# Observations: the mesh model, applied by hand

Cluster `kind-bdd-mesh-1`, Istio 1.32.1. Run from `bdd-mesh/`, in this order: `make demo-up`,
`make demo-check`, `make demo-approve`, `make demo-check`, `make demo-inspect`.

## 1. Before approval

No ServiceEntry exists, so the client sidecar has no route for echo. The call gets HTTP `000`
and curl exit `56` (connection closed). It does not get a 502.

```text
$ make demo-check
curl: HTTP 000, curl exit 56
curl-other: HTTP 000, curl exit 56
FAIL: want curl=200, curl-other=403
```

## 2. After approval

Both clients see echo. Only `curl` passes the policy.

```text
$ make demo-approve
trust domain: cluster.local
serviceentry.networking.istio.io/echo created
authorizationpolicy.security.istio.io/allow-curl-to-echo created
workloadentry.networking.istio.io/echo created

$ make demo-check
curl: HTTP 200, curl exit 0
curl-other: HTTP 403, curl exit 0
PASS
```

The body of the 403 is `RBAC: access denied`.

## 3. IP auto-allocation and the DNS proxy

The ServiceEntry has no `spec.addresses`. Istio fills `status.addresses`:

```text
host echo.ns-server.svc.cluster.local  value 240.240.0.1
host echo.ns-server.svc.cluster.local  value 2001:2::1
```

The `curl` sidecar DNS proxy returns `240.240.0.1`, not the Service ClusterIP
(`10.96.255.199`):

```text
* Established connection to echo.ns-server.svc.cluster.local (240.240.0.1 port 8000)
```

So the ServiceEntry does not need `spec.addresses`.

## 4. Endpoints in the `curl` sidecar

The command is `pilot-agent request GET clusters` in the `istio-proxy` container.
`make demo-inspect` runs it. The cluster `outbound|8000||echo.ns-server.svc.cluster.local`
holds one endpoint: `10.244.0.6:8080`, the echo pod IP and target port. Its health flag is
`healthy`. The EDS dump shows `tlsMode: istio` in the endpoint metadata.

The WorkloadEntry and the pod have the same IP and port, so this output alone does not show
the source of the endpoint. Section 5 removes the WorkloadEntry to find it.

## 5. The endpoint comes from the WorkloadEntry

`make demo-unexport` deletes the WorkloadEntry `echo`. The ServiceEntry, the
AuthorizationPolicy and the pod stay. Both clients now get 503 with the body
`no healthy upstream`. The cluster stays, but it has no endpoint:

```text
$ make demo-check
curl: HTTP 503, curl exit 0
curl-other: HTTP 503, curl exit 0
FAIL: want curl=200, curl-other=403
```

`make demo-approve` writes the WorkloadEntry again, and `make demo-check` shows PASS.

- The one endpoint comes from the WorkloadEntry only. The pod still runs, but its Kubernetes
  endpoint is not in the cluster. The port name `http-mesh` keeps it out.
- Envoy has no duplicate addresses to merge. This lab does not show what Envoy does with true
  duplicates.
