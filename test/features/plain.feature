Feature: Retries with no Go, on the stock nats_jetstream input
  A failed message is rejected and JetStream redelivers it at once. The
  pipeline (config/pipeline.yaml) counts the deliveries, then dead letters.

  Background:
    Given there is no JetStream stream "DEMO"
    And a JetStream stream "DEMO" on subjects "demo.>"

  Scenario: Retried until it works
    Given the plain pipeline is running with:
      | MAX_RETRIES | 3 |
    When I publish "flaky" to "demo.in"
    Then "flaky" is processed after 3 retries

  Scenario: Dead letter after the last retry
    Given the plain pipeline is running with:
      | MAX_RETRIES | 3 |
    When I publish "please fail" to "demo.in"
    Then "please fail" is dead lettered after 3 retries
