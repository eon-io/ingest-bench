# Eon Yukon · 1376 MB/s uniform keys · with compaction

**63 vCPU and 228 GiB ingested 1 million rows/s for an hour and compacted the table as it went.** All
3,602,067,456 rows landed exactly once, and the final table, after compaction, verified exact in the cluster.

| | |
|---|---|
| Freshness, p50 / p95 / max | 59 / 74 / 79 s (bounds: 90 s p95, 120 s max) |
| Exactness | no rows lost or duplicated |
| Caught up after the producer stopped | 50 s |
| Commits | 120 ingest and 108 compaction commits; ingest every 30 s, never more than 32 s apart |
| Files | 5,047 live files, 995 GB, median 276 MiB; 39% are under 32 MiB, because the newest minutes are not compacted yet |
| Version | `4aae9978` · [run spec](../../../../../specs/tracks/events-1mrps-uniform/aws-1mrps-unif-eon-compact-dedup.yaml) · [result JSON](result.json) |

The fleet is the [ingest-only fleet](../23-38-24Z/README.md) plus seven compactors, the same as the
[skewed run](../../../events-1mrps-skew/2026-10-22/20-03-43Z/README.md).
The [Spark run with its rewrite sidecar](../../../../spark/events-1mrps-uniform/2026-10-22/02-12-21Z/README.md) needed
135 vCPU for compaction alone, against 28 here, and its live files moved between about 13,000 and 24,000.
Every engine is compared in the [results table](../../../../RESULTS.md).

## Fleet and how busy it was

| Role | Pods | Each | Machine | CPU used | Memory peak |
|---|---:|---|---|---|---|
| Reader | 4 | 2 vCPU · 5 GiB | m8g.4xlarge | 56–61% | 72% |
| Writer | 5 | 5 vCPU · 28 GiB | m8g.4xlarge | 69–78% | 24–26 GiB |
| Committer | 1 | 2 vCPU · 12 GiB | m8g.2xlarge | 14% | 10 GiB |
| Compactor | 7 | 4 vCPU · 8 GiB | m8g.4xlarge | 48–50% | 8 GiB, at or near the limit |

No pod restarted, and no source data was redelivered.

## Compaction

- Files under 256 MiB are candidates. A group of at least 8 qualifies with no minimum saving, as in the Spark
  rewrite sidecar. Output files target 512 MiB.
- Tasks came in bursts every 4 to 5 minutes, and each burst finished within 5 minutes.
- Rewrites were 62% of all bytes the run wrote.

## Engine settings

Ingest uses the [ingest-only run's](../23-38-24Z/README.md#engine-settings) settings, with source dedup on.

## Setup

- Kafka: 192 partitions keyed by `partition_key` (512 keys, uniform), round-robin partition assignment,
  Confluent-framed Avro, lz4.
- Six brokers (c8gn.8xlarge, 15 vCPU and 57 GiB each, 3000 GiB gp3 volumes), replication factor 3.
- 69 producer shards. The producer was never the bottleneck.
