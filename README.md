# STREAMD: Event Broker
A single-node, Kafka-style event broker written in Rust: append-only segmented log on disk, custom binary protocol over TCP, consumer groups with offset tracking, at-least-once delivery and tunable durability (fsync policies).

## v1 Scope

- multiple topics
- single partition per topic
- consumer groups with offset commit + at-least-once redelivery
- fsync policies
- segment rotation + retention by size/age
- sparse index
- Prometheus metrics endpoint
- custom binary protocol over TCP.

## Targets

| Metric                                            | Target                                                |
| ------------------------------------------------- | ----------------------------------------------------- |
| Produce throughput, 1 KiB msgs, fsync=never       | ≥ 50,000 msg/s                                        |
| Produce throughput, fsync=everysec (group commit) | ≥ 10,000 msg/s                                        |
| Fetch p99 latency (local, warm cache)             | < 5 ms                                                |
| Crash recovery (kill -9 mid-write)                | No corruption; torn tail truncated, log replays clean |
| Redis Streams comparison                          | Published table + charts, same hardware               |

