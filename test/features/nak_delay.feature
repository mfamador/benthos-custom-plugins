Feature: NATS JetStream input with NAK delay
  Messages that fail processing are redelivered after a delay,
  not immediately.

  Background:
    Given there is no JetStream stream "DEMO"
    And the pipeline "pipelines/nak_delay.yaml" is running

  Scenario: The input creates the stream
    Then the stream "DEMO" exists on subjects "demo.>"

  Scenario: A successful message is delivered once
    When I publish "hello" to "demo.ok"
    Then "hello" is processed after 1 delivery

  Scenario: A failed message is redelivered after nak_delay
    When I publish "please fail" to "demo.fail"
    Then "please fail" is processed after 3 deliveries
    And the deliveries of "please fail" are at least 2s apart

  Scenario: The nak_delay_until header overrides nak_delay
    When I publish "fail later" to "demo.fail" with nak_delay_until 5s from now
    Then "fail later" is processed after 3 deliveries
    And delivery 2 of "fail later" is at least 4s after delivery 1
