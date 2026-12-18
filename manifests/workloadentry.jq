# Input: the echo pod as JSON. Output: the WorkloadEntry for it.
{
  apiVersion: "networking.istio.io/v1",
  kind: "WorkloadEntry",
  metadata: {name: "echo", namespace: "ns-server"},
  spec: {
    address: .status.podIP,
    labels: (.metadata.labels + {"mesh.lab/export": "echo"}),
    serviceAccount: "echo",
    ports: {"http-mesh": 8080}
  }
}
