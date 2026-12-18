@smoke
Feature: Only the approved client can call a server

  Scenario: Only the approved client can call echo
    Given the workloads:
      | name       | role | namespace |
      | echo       | echo | ns-server |
      | curl       | curl | ns-client |
      | curl-other | curl | ns-client |
    And "curl" is approved to call "echo"
    Then the responses are eventually:
      | from       | to   | path | status |
      | curl       | echo | /    | 200    |
      | curl-other | echo | /    | 403    |
