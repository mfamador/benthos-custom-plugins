Feature: Retries with backoff in the input, from JetStream's delivery count
  A failed message is rejected and the input NAKs it with a delay that grows
  with each delivery (nak_backoff). The pipeline (config/pipeline-reject.yaml)
  republishes nothing, so the arrival time shows the backoff.

  Background:
    Given there is no JetStream stream "REJECT"

  Scenario: Exponential backoff
    Given the reject pipeline is running with:
      | RETRY_BACKOFF | exponential |
    When I publish "flaky" to "reject.in"
    Then "flaky" reaches "done.reject" after 3 retries, 7 seconds after it was published

  Scenario: Linear backoff
    Given the reject pipeline is running with:
      | RETRY_BACKOFF | linear |
    When I publish "flaky" to "reject.in"
    Then "flaky" reaches "done.reject" after 3 retries, 6 seconds after it was published

  Scenario: The backoff is capped
    Given the reject pipeline is running with:
      | MAX_RETRY_INTERVAL | 2 |
    When I publish "flaky" to "reject.in"
    Then "flaky" reaches "done.reject" after 3 retries, 5 seconds after it was published

  Scenario: Dead letter after the last retry
    Given the reject pipeline is running with:
      | RETRY_BACKOFF | exponential |
    When I publish "please fail" to "reject.in"
    Then "please fail" reaches "dead.reject" after 3 retries, 7 seconds after it was published
