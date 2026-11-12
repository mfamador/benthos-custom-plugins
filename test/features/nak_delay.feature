Feature: NATS JetStream input with NAK delay
  Messages that fail processing are redelivered after a delay that
  grows exponentially, not immediately.

  Background:
    Given there is no JetStream stream "DEMO"

  Scenario: The input creates the stream
    When the pipeline "pipelines/nak_delay.yaml" is running
    Then the stream "DEMO" exists on subjects "demo.>"

  Scenario: The input updates a consumer whose max_ack_pending changed
    Given a JetStream stream "DEMO" on subjects "demo.>"
    And a durable consumer "test" on "DEMO" with max_ack_pending 10
    When the pipeline "pipelines/nak_delay.yaml" is running
    Then the consumer "test" on "DEMO" has max_ack_pending 100

  Scenario: A successful message is delivered once
    Given the pipeline "pipelines/nak_delay.yaml" is running
    When I publish "hello" to "demo.ok"
    Then "hello" is processed after 1 delivery

  Scenario: Redeliveries back off exponentially
    Given the pipeline "pipelines/nak_delay.yaml" is running
    When I publish "please fail" to "demo.fail"
    Then "please fail" is processed after 4 deliveries
    And delivery 2 of "please fail" is at least 1s after delivery 1
    And delivery 3 of "please fail" is at least 2s after delivery 2
    And delivery 4 of "please fail" is at least 4s after delivery 3

  Scenario: The nak_delay_until header overrides the backoff
    Given the pipeline "pipelines/nak_delay.yaml" is running
    When I publish "fail later" to "demo.fail" with nak_delay_until 5s from now
    Then "fail later" is processed after 4 deliveries
    And delivery 2 of "fail later" is at least 4s after delivery 1
