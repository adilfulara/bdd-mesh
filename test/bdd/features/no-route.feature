@smoke
Feature: A client with no approval cannot reach a server

  Scenario: A client with no approval gets no route to the server
    Given the workloads:
      | name | role | namespace |
      | echo | echo | ns-server |
      | curl | curl | ns-client |
    Then the responses are eventually:
      | from | to   | path | status |
      | curl | echo | /    | 000    |
