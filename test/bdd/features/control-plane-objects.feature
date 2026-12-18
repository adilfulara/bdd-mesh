@smoke
Feature: The control plane writes one policy per approval

  Scenario: The control plane writes one policy per approval
    Given the workloads:
      | name       | role | namespace | revision  |
      | echo       | echo | ns-server | $mesh_rev |
      | curl       | curl | ns-client | $mesh_rev |
      | curl-other | curl | ns-client |           |
    And "curl" is approved to call "echo"
    Then the objects eventually match:
      | resource            | namespace | name                   | jq                                                                                                 |
      | namespace           |           | ${namespace:ns-server} | .metadata.labels["istio.io/rev"] == $mesh_rev                                                      |
      | authorizationpolicy | ns-server | allow-curl-to-echo     | .spec.rules[0].from[0].source.principals == [$trust_domain + "/ns/${namespace:ns-client}/sa/curl"] |
    And the objects eventually do not exist:
      | resource            | namespace | name                     |
      | authorizationpolicy | ns-server | allow-curl-other-to-echo |
