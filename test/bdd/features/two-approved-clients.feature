@smoke
Feature: A server can approve more than one client

  Scenario: Two approved clients both get 200
    Given the workloads:
      | name   | role | namespace |
      | echo   | echo | ns-server |
      | curl-a | curl | ns-client |
      | curl-b | curl | ns-client |
    And "curl-a" is approved to call "echo"
    And "curl-b" is approved to call "echo"
    Then the responses are eventually:
      | from   | to   | path | status |
      | curl-a | echo | /    | 200    |
      | curl-b | echo | /    | 200    |
