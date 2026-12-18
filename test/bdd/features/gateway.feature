@smoke
Feature: Exposed servers answer through the ingress gateway

  Scenario: An exposed server answers through the ingress gateway
    Given the workloads:
      | name | role | namespace |
      | echo | echo | ns-server |
    And "echo" is exposed at "echo.example.com"
    Then the gateway responses are eventually:
      | host              | path | status |
      | echo.example.com  | /get | 200    |
      | other.example.com | /get | 404    |
