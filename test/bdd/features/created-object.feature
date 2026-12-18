@smoke
Feature: Created objects can use variables

  Scenario: A created object takes its values from variables
    When the object is created:
      """yaml
      apiVersion: v1
      kind: ConfigMap
      metadata: {name: cfg, namespace: ns-server}
      data:
        host: $echo_host
        url: "http://echo.${namespace:ns-server}.svc.cluster.local"
      """
    Then the objects eventually match:
      | resource  | namespace | name | jq                                                                  |
      | configmap | ns-server | cfg  | .data.host == $echo_host                                            |
      | configmap | ns-server | cfg  | .data.url == "http://echo.${namespace:ns-server}.svc.cluster.local" |
      | configmap | ns-server | cfg  | .metadata.labels["mesh.lab/scenario"] == $suffix                    |
