"""Client-side connectivity shared by the producer, the Flink job and the tools.

One switch per concern, so the same code runs on the local stack and on AWS:
- clients.wire     Confluent (Redpanda) vs AWS Glue Schema Registry framing
- clients.kafka    plaintext (Redpanda) vs MSK IAM auth, for librdkafka and Java clients
- clients.registry schema lookup/registration against either registry
"""
