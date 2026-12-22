# Eon Yukon · 1376 MB/s uniform keys · ingest only

**21 vCPU and 44 GiB kept up with 1 million rows/s for an hour.** All 3,602,067,456 rows landed exactly once,
verified in the cluster.

| | |
|---|---|
| Freshness, p50 / p95 / max | 62 / 76 / 79 s (bounds: 90 s p95, 120 s max) |
| Exactness | no rows lost or duplicated |
| Caught up after the producer stopped | 44 s |
| Commits | 121, every 30 s, never more than 31 s apart |
| Files | 55,606 live files, 1,171 GB, median 21 MiB (compaction off) |
| Version | `c2fcd6779` · [run spec](../../../../../specs/tracks/events-1mrps-uniform/aws-1mrps-unif-yukon-dedup.yaml) · [result JSON](result.json) |

The [skewed run](../../../events-1mrps-skew/2026-12-21/17-18-11Z/README.md) used the same fleet. The
[October run](../../2026-10-22/23-38-24Z/README.md) on this track needed 35 vCPU and 172 GiB.
Every engine is compared in the [results table](../../../../RESULTS.md).

## Fleet and how busy it was

| Role | Pods | Each | Machine | CPU used | Memory peak |
|---|---:|---|---|---|---|
| Reader | 2 | 2 vCPU · 4 GiB | m9g.4xlarge | 84% | 2.9–3.0 GiB |
| Writer | 4 | 4 vCPU · 8 GiB | m9g.4xlarge | 78–84% | 7.4–7.7 GiB |
| Committer | 1 | 1 vCPU · 4 GiB | m9g.2xlarge | 9% | 3.0 GiB |

Each m9g.4xlarge ran one reader and two writers. No pod restarted, and no source data was redelivered.

## Engine settings

The engine sizes its readers' and writers' buffers, threads and memory from the pod it runs in; the run sets none of
them.

- Commits every 30 s.
- Writers flush a batch once its oldest row reached Kafka 45 s earlier, and keep each batch open at least 20 s.
- 128 MiB row groups and zstd level 1 Parquet. Writers choose each column's encoding from a sample of its values.
- Source dedup on: data redelivered after a restart is not committed twice. The committer holds the dedup index.
- Compaction off.

## Setup

- Kafka: 192 partitions keyed by `partition_key` (512 keys, uniform), round-robin partition assignment,
  Confluent-framed Avro, lz4.
- Six brokers (c8gn.8xlarge, 15 vCPU and 57 GiB each, 3000 GiB gp3 volumes), replication factor 3.
- 69 producer shards. The producer was never the bottleneck.
