@smoke
Feature: The approval does not depend on the server settings

  Scenario: A server with changed settings still follows the approval
    Given the workloads:
      | name       | role | namespace | replicas | port      |
      | echo       | echo | ns-server | 1        | 9000:8080 |
      | curl       | curl | ns-client |          |           |
      | curl-other | curl | ns-client |          |           |
    And "curl" is approved to call "echo"
    Then the responses are eventually:
      | from       | to   | path | status |
      | curl       | echo | /    | 200    |
      | curl-other | echo | /    | 403    |
