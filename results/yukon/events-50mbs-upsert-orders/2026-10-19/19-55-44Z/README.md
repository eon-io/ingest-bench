# Eon Yukon · 50 MB/s upsert orders · ingest only

**4 vCPU and 10 GiB kept up with 50 MB/s of order updates for an hour.** The table held the newest version of every
order, verified against the corpus at every sampled snapshot.

| | |
|---|---|
| Freshness, p50 / p95 / max | 63 / 81 / 93 s (bounds: 90 s p95, 120 s max) |
| Caught up after the producer stopped | 71 s |
| Files | 431 live files, 176 GB, median 507 MiB; 16% are under 32 MiB. 23 deletion-vector files |
| Version | `d073b147` · [run spec](../../../../../specs/tracks/events-50mbs-upsert-orders/aws-50mbs-orders-eon.yaml) · [result JSON](result.json) |

Every engine is compared in the [results table](../../../../RESULTS.md).

## Fleet and how busy it was

| Role | Pods | Each | Machine | CPU used | Memory peak |
|---|---:|---|---|---|---|
| Reader | 1 | 1 vCPU · 3 GiB | m8g.4xlarge | 20% | 57% |
| Writer | 1 | 2 vCPU · 4 GiB | m8g.4xlarge | 20% | 66% |
| Committer | 1 | 1 vCPU · 3 GiB | m8g.4xlarge | 28% | 78% |

In the hour's last ten minutes the committer took 26 s to apply each 30 s batch of changes. No commit was deferred.
The table holds about five rows for each live row.

## Engine settings

- Upsert on the primary key (`event_id`, `partition_key`). The row with the higher `id` is the newer version and
  replaces the older one. Deletes are deletion vectors on a v3 table.
- Commits every 30 s.
- Writers flush a batch at 512 MiB or after 30 s.
- zstd level 1 Parquet.
- Compaction off and source dedup off.

## Setup

- Kafka: 48 partitions, `event_id` keys, corpus partition assignment, Confluent-framed Avro, lz4.
- Three brokers requested 6 vCPU and 24 GiB each on m8g.2xlarge nodes, with 1000 GiB gp3 volumes at 400 MiB/s.
- Four producer shards. The producer was never the bottleneck.
