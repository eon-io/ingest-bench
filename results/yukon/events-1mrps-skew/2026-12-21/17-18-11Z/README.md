# Eon Yukon · 1376 MB/s skewed keys · ingest only

**21 vCPU and 44 GiB kept up with 1 million rows/s for an hour.** All 3,602,067,456 rows landed exactly once,
verified in the cluster.

| | |
|---|---|
| Freshness, p50 / p95 / max | 61 / 75 / 78 s (bounds: 90 s p95, 120 s max) |
| Exactness | no rows lost or duplicated |
| Caught up after the producer stopped | 51 s |
| Commits | 122, every 30 s, never more than 31 s apart |
| Files | 49,436 live files, 1,112 GB, median 8 MiB (compaction off); the hottest partitions write files up to 649 MiB |
| Version | `a3e3696fc` · [run spec](../../../../../specs/tracks/events-1mrps-skew/aws-1mrps-skew-yukon-dedup.yaml) · [result JSON](result.json) |

The [uniform run](../../../events-1mrps-uniform/2026-12-21/15-38-39Z/README.md) used the same fleet. The
[October run](../../2026-10-22/22-27-37Z/README.md) on this track needed 35 vCPU and 172 GiB.
Every engine is compared in the [results table](../../../../RESULTS.md).

## Fleet and how busy it was

| Role | Pods | Each | Machine | CPU used | Memory peak |
|---|---:|---|---|---|---|
| Reader | 2 | 2 vCPU · 4 GiB | m9g.4xlarge | 80–82% | 2.9–3.1 GiB |
| Writer | 4 | 4 vCPU · 8 GiB | m9g.4xlarge | 76–81% | 7.2–7.4 GiB |
| Committer | 1 | 1 vCPU · 4 GiB | m9g.2xlarge | 9% | 1.6 GiB |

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

- Kafka: 192 partitions keyed by `partition_key` (512 keys, Zipf alpha 1), round-robin partition assignment,
  Confluent-framed Avro, lz4.
- Six brokers (c8gn.8xlarge, 15 vCPU and 57 GiB each, 3000 GiB gp3 volumes), replication factor 3.
- 69 producer shards. The producer was never the bottleneck.
