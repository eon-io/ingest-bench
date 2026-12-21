# Eon Yukon · 1376 MB/s skewed keys · ingest only

**35 vCPU and 172 GiB kept up with 1 million rows/s for an hour.** All 3,602,067,456 rows landed exactly once,
verified in the cluster.

| | |
|---|---|
| Freshness, p50 / p95 / max | 61 / 74 / 78 s (bounds: 90 s p95, 120 s max) |
| Exactness | no rows lost or duplicated |
| Caught up after the producer stopped | 40 s |
| Commits | every 30 s, never more than 32 s apart |
| Files | 53,917 live files, 1,061 GB, median 7 MiB (compaction off); the hottest partitions write files up to 120 MiB |
| Version | `4aae9978` · [run spec](../../../../../specs/tracks/events-1mrps-skew/aws-1mrps-skew-eon-dedup.yaml) · [result JSON](result.json) |

The [uniform run](../../../events-1mrps-uniform/2026-10-22/23-38-24Z/README.md) used the same fleet.
Every engine is compared in the [results table](../../../../RESULTS.md).

## Fleet and how busy it was

| Role | Pods | Each | Machine | CPU used | Memory peak |
|---|---:|---|---|---|---|
| Reader | 4 | 2 vCPU · 5 GiB | m8g.4xlarge | 56–62% | 64% |
| Writer | 5 | 5 vCPU · 28 GiB | m8g.4xlarge | 56–75% | 13–23 GiB |
| Committer | 1 | 2 vCPU · 12 GiB | m8g.2xlarge | 6% | 9 GiB |

Readers and writers ran one per node. No pod restarted, and no source data was redelivered.

## Engine settings

- Commits every 30 s.
- Writers flush a batch once its oldest row reached Kafka 45 s earlier, and keep each batch open at least 20 s.
- 64 MiB row groups, zstd level 1 Parquet, and no dictionary encoding on 23 high-cardinality columns.
- Source dedup on: data redelivered after a restart is not committed twice. The committer holds the dedup index.
- Compaction off.

## Setup

- Kafka: 192 partitions keyed by `partition_key` (512 keys, Zipf alpha 1), round-robin partition assignment,
  Confluent-framed Avro, lz4.
- Six brokers (c8gn.8xlarge, 15 vCPU and 57 GiB each, 3000 GiB gp3 volumes), replication factor 3.
- 69 producer shards. The producer was never the bottleneck.
