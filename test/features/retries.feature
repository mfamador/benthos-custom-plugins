Feature: Retries with backoff through nak_delay_until
  A failed message is republished with num_retries and nak_delay_until
  headers, and the input holds it until then. The pipeline (config/pipeline-backoff.yaml)
  decides the backoff.

  Background:
    Given there is no JetStream stream "DEMO"

  Scenario: The input creates the stream
    When the backoff pipeline is running
    Then the stream "DEMO" exists on subjects "demo.>"

  Scenario: The input updates a consumer whose max_ack_pending changed
    Given a JetStream stream "DEMO" on subjects "demo.>"
    And a durable consumer "demo" on "DEMO" with max_ack_pending 10
    When the backoff pipeline is running
    Then the consumer "demo" on "DEMO" has max_ack_pending 1024

  Scenario: A successful message is processed without retries
    Given the backoff pipeline is running
    When I publish "hello" to "demo.in"
    Then "hello" is processed after 0 retries

  Scenario: Exponential backoff
    Given the backoff pipeline is running with:
      | RETRY_BACKOFF | exponential |
    When I publish "please fail" to "demo.in"
    Then "please fail" is retried after 1, 2, 4 seconds
    And "please fail" is dead lettered after 3 retries

  Scenario: Linear backoff
    Given the backoff pipeline is running with:
      | RETRY_BACKOFF | linear |
    When I publish "please fail" to "demo.in"
    Then "please fail" is retried after 1, 2, 3 seconds
    And "please fail" is dead lettered after 3 retries

  Scenario: The backoff is capped
    Given the backoff pipeline is running with:
      | MAX_RETRY_INTERVAL | 2 |
    When I publish "please fail" to "demo.in"
    Then "please fail" is retried after 1, 2, 2 seconds

  Scenario: A flaky message succeeds on a retry
    Given the backoff pipeline is running with:
      | MAX_RETRIES | 5 |
    When I publish "flaky" to "demo.in"
    Then "flaky" is processed after 3 retries
