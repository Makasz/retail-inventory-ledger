# The ledger on ClickHouse and dbt

The same rules as the [SQLite version](../README.md), on tools that a retailer with many stores would use.

```mermaid
flowchart LR
    P[(PostgreSQL<br/>inbox)] -->|write-ahead log| D[Debezium]
    D --> R[Redpanda]
    R --> B[(ClickHouse<br/>bronze)]
    B --> S[dbt: silver<br/>contract, versions]
    S --> G[dbt: gold<br/>balances, gaps]
    G <-->|compare every row| L[SQLite ledger]
```

## Run it

You need Docker, Python 3.11 or later, and about 1.5 GB of free memory. From the root of the repository:

```bash
pip install -e ".[warehouse]"
make warehouse-up       # start the containers
make warehouse-check    # send the messages, build, compare
make warehouse-down     # remove the containers and their data
```

The check takes under a minute:

```text
11,361 messages in 423 batches

Snapshot of the first half (dbt build: 4 s)
  daily balances           2,853  identical
  gaps                       628  identical
  quarantined messages       454  identical

Second half, captured live (dbt build: 4 s)
  daily balances           3,804  identical
  gaps                       287  identical
  quarantined messages       499  identical

Everything delivered twice (dbt build: 3 s)
  daily balances           3,804  identical
  gaps                       287  identical
  quarantined messages       499  identical
```

To look around afterwards: `docker compose -f warehouse/compose.yaml exec clickhouse clickhouse-client --user ledger --password ledger`, then `SELECT * FROM gold.daily_inventory LIMIT 10`.

## Where to look

| File | What it does |
|---|---|
| [`parsed_messages.sql`](dbt/models/silver/parsed_messages.sql) | The producer contract in SQL, with a reason for each rejected message |
| [`gaps.sql`](dbt/models/gold/gaps.sql) | Finds missing messages, and the days they could have changed |
| [`daily_inventory.sql`](dbt/models/gold/daily_inventory.sql) | Running balances that restart at each count, and whether to trust them |
| [`schema.yml`](dbt/models/schema.yml) and [`tests/`](dbt/tests) | dbt unit and data tests |
| [`check.py`](check.py) | The comparison with the SQLite version |

## What the comparison found

On valid messages, both versions agreed from the first complete run. On awkward payloads they didn't:

- `JSONExtractString` turns a number into text, so a numeric store name was accepted.
- `JSONExtractInt` returns 0 for an integer beyond 2⁶³, so an absurd quantity became zero stock.
- Python accepts integers of any size in fields that nobody reads. ClickHouse rejects the whole payload.

The first two were errors in the SQL, and the third led to a [stricter contract](../docs/decisions/0004-strict-contract.md). None of them would have raised an error in production.

[Decision 5](../docs/decisions/0005-warehouse.md) covers why every run rebuilds all tables, and what is lost without transactions across tables.
