# Incremental Warehouse Lab

[![Tests](https://github.com/BRAHMAREDDY-MADDIREDDY/incremental-warehouse-lab/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/BRAHMAREDDY-MADDIREDDY/incremental-warehouse-lab/actions/workflows/tests.yml)

A runnable, AI-assisted portfolio learning prototype for **incremental data engineering**. Synthetic e-commerce order snapshots demonstrate event replay, deduplication, corrections, version-aware merges, transactional ingestion and reliable daily revenue metrics.

**Résumé (FR)** : prototype pédagogique de data engineering créé avec assistance IA, sur des commandes e-commerce synthétiques. Le pipeline Python/SQLite illustre les couches bronze, silver et gold, le chargement incrémental, les corrections tardives, le contrôle des doublons et la validation indépendante des agrégats. Les tests démontrent notamment l'idempotence et l'annulation transactionnelle d'un lot invalide. Aucun entrepôt distribué ni environnement de production n'est utilisé.

## Architecture

```text
JSONL batches  -->  Bronze (immutable event IDs)
                        |
                        v
                 Silver (latest version per order)
                        |
                        v
                 Gold (business-date KPIs)
```

| Layer | Grain | Responsibility |
|---|---|---|
| Bronze | One row per unique event ID | Accept exact retries; reject conflicting IDs or incompatible snapshots for the same order/version |
| Silver | One row per order ID | Retain the highest version, even if older versions arrive later |
| Gold | One row per business date | Count all orders, paid orders, and paid-only revenue in integer cents |

A batch is one SQLite transaction. Invalid input fails the entire batch, leaving previously committed data intact. Only orders with newly accepted events are considered for silver updates; only dates whose order state changed are rebuilt in gold. If a correction moves an order to another date, **both the old and new partitions** are rebuilt; empty dates disappear. An independent audit recomputes expected silver rows with SQL ranking and gold totals in Python.

## Quick start

Python 3.11 or 3.12; standard library only. Start with a new database path.

```sh
python warehouse.py --db demo.db ingest data/batch_01.jsonl
python warehouse.py --db demo.db ingest data/batch_02.jsonl
python warehouse.py --db demo.db ingest data/batch_02.jsonl
python warehouse.py --db demo.db report
python warehouse.py --db demo.db audit
python -m unittest -v
```

### Expected, observed results from the supplied data

| Batch | New events | Exact replays | Updated orders | Rebuilt dates |
|---|---:|---:|---:|---:|
| 01 | 4 | 0 | 4 | 3 |
| 02 | 6 | 1 | 4 | 3 |
| 02 (retry) | 0 | 7 | 0 | 0 |

Batch 02:
* Cancels order O102, reducing paid revenue on January 3.
* Completes pending O103 and inserts O105 version 2 before its older version 1 arrives.
* Moves O104 from January 5 to January 3, removing the now-empty January 5 aggregate.
* Accepts a semantically identical O105 version 2 under another event ID without inflating the silver or gold counts.

The final report has 10 unique bronze events, 5 silver orders:

| Order date | Total orders | Paid orders | Paid revenue (cents) |
|---|---:|---:|---:|
| 2027-01-03 | 3 | 2 | 1800 |
| 2027-01-04 | 2 | 2 | 2500 |

The audit reports three passing checks. It exits 1 if materialized data diverges from source. Invalid input or an event conflict exits 2 with an explanation; the CLI exits 0 on success. Run on a copy or a fresh database to repeat the example.

## Input contract and design choices

Each nonblank line must be valid UTF-8 JSON. Each line is a complete order snapshot containing exactly `event_id`, `order_id`, integer `version` (positive and monotonic in the source system), `order_date` (ISO YYYY-MM-DD), `status` (pending, paid, cancelled) and nonnegative integer `amount_cents`. It is not a partial update. Blank lines are ignored. IDs cannot have outer whitespace. Event IDs are immutable; the same ID with different content fails. Separate IDs with identical order/version snapshots are permitted because they may be producer retries; conflicting versions fail regardless of age. Money is in integer cents to avoid floating-point rounding error.

Version order determines the authoritative snapshot, not arrival order. We recompute only affected dates, rather than apply signed deltas, avoiding double counting while retaining straightforward metric semantics. No revenue is attributed to pending or cancelled orders.

## Interview walkthrough

1. Explain why `event_id` and `order_id` identify different grains, and why retaining history in bronze helps auditability.
2. Run batch 02 again. Why don't late arrivals or duplicate deliveries increase revenue?
3. Explain why both old and new partition dates need rebuilding when a correction changes order_date.
4. Explain what happens when a batch first inserts a valid row, then contains a conflicting event: no partial warehouse changes commit.
5. Describe a production extension: staging, schema evolution, warehouse MERGE, partition pruning, orchestrator-managed retries, freshness SLAs, alerting and data lineage.

## Limits and provenance

This is a small **SQLite/Python learning prototype** with hand-written synthetic fixtures, generated with AI assistance. It uses no employer, customer or production data. It does not execute dbt, Snowflake, Airflow or Spark, demonstrate distributed scaling, process concurrent streaming messages, benchmark performance, or imply production experience. The source must supply trustworthy monotonic versions, full snapshots, and consistent single-currency cents. A production system would need schema governance, richer status/refund logic, workload-aware indexing and partitioning, orchestration, secrets management, access controls, retention and monitoring. The audit is an intentionally small full-scan validation; it is not automatically executed for every batch.
