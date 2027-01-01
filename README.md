# Retail Inventory Ledger

[![CI](https://github.com/Makasz/retail-inventory-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/Makasz/retail-inventory-ledger/actions/workflows/ci.yml)

Works out how much stock each store has, from events that arrive duplicated, late, out of order, corrected, or not at all. When a missing event could have changed a balance, that balance is marked `suspect`.

There are two versions, and a check that they agree on every balance:

- **Reference:** Python and SQLite, with no runtime dependencies. Small enough to read in one sitting.
- **[Warehouse](warehouse/):** PostgreSQL change capture, Redpanda, ClickHouse and dbt.

Try the reference version first:

```bash
make demo
```

```text
Sent 18,232 messages, received 18,738, quarantined 6.
Checked 2,800 daily balances against the reference.

Naive pipeline
  wrong, with no warning                 2,684    95.9%
Ledger
  verified                               1,818    64.9%
  suspect                                  982    35.1%
  wrong, and marked suspect                 75     2.7%
  wrong, with no warning                     0     0.0%
```

The demo simulates 28 days in five stores, with 3% of messages duplicated, 5% delayed by up to five days, and about 0.1% lost, corrupted or contradicted. The naive pipeline applies every readable message once, in order of arrival.

## The problem

A wrong stock level that looks right is worse than a missing one: it triggers a bad order or hides an empty shelf. Deduplication and retries repair many faults, but they can't recover a sale that never arrived. The pipeline has to know that something is missing, and which balances it affects.

## How it works

```mermaid
flowchart LR
    S[Store messages] --> B[(Bronze<br/>as received)]
    B --> V{Contract}
    V -->|valid| M[(Silver<br/>every version)]
    V -->|invalid| Q[(Quarantine)]
    M --> G[(Gold<br/>daily balances)]
    M --> T[Gap detection]
    T -->|verified or suspect| G
```

| Fault | Response |
|---|---|
| Duplicate message or batch | Counted once, by content |
| Late or out-of-order message | Recomputes that store from the affected day onwards |
| Correction | The highest version wins, whichever arrives first |
| Lost or unreadable message | Leaves a hole in the store's sequence numbers, so affected balances become `suspect` |
| Two different payloads for one message | Neither is trusted, so it is treated as missing |
| Crash halfway through | One transaction: nothing changes, and a retry is safe |

A physical stock count clears the suspicion, because it replaces everything before it. So does the missing message, if it turns up.

Every version is kept with the time it was received, so the ledger can also answer "what did we believe then?":

```python
ledger.on_hand("store-01", "SKU-007", at="2026-01-10T12:00:00")
ledger.on_hand("store-01", "SKU-007", at="2026-01-10T12:00:00", known_at="2026-01-11T06:00:00")
```

## How it is tested

`make test` covers each rule with a scenario small enough to check by hand, then checks these properties over 25 random histories with far harsher faults than the demo:

- No wrong balance is ever marked `verified`.
- Duplicates and delays alone are fully repaired.
- Updating incrementally gives the same result as rebuilding from bronze, in any arrival order.
- Gold agrees with a separate SQL implementation of the same balance.

`make warehouse-check` then sends 25 of these histories and about 370 deliberately awkward payloads through the warehouse, and compares every balance, gap and quarantined message with the reference.

The reference balances come from the simulator, which shares no logic with the pipeline.

## Performance

`make bench` loads 399,330 messages for 20 stores, 50 SKUs and 60 days. Measured once on a shared cloud machine:

| | Time |
|---|---|
| Full rebuild | 12.0 s |
| Update for the last day | 2.0 s |
| Full rebuild in the warehouse (`dbt run`) | 2.0 s |

All three give identical results. The SQLite update still reads the full history of each affected store, so its cost grows with that history. The warehouse rebuilds everything as fast as SQLite updates one day, so it has no incremental logic yet. [Decision 5](docs/decisions/0005-warehouse.md) explains when that should change.

## Limits

- **One false message on its own is undetectable.** If a well-formed but wrong message arrives and the true one never does, nothing downstream can tell. An earlier simulator produced this case by accident, and it appeared as silent errors in a longer random run. Preventing it needs a checksum from the producer.
- **A store that has never sent anything is invisible.** There is no list of expected stores.
- **Suspicion is broad.** Sequence numbers belong to the store, so one lost message casts doubt on every SKU there until its next count. In the demo, 982 balances are suspect and 75 of them are wrong.
- **Corrections must be sent on the day of the event.** [Decision 2](docs/decisions/0002-bounded-gaps.md) explains why.
- **The warehouse setup is for local use and CI.** One node each, public passwords and no monitoring.

Ideas for what comes next are in the [roadmap](ROADMAP.md).

## Design decisions

1. [SQLite instead of a distributed stack](docs/decisions/0001-sqlite.md)
2. [Gaps are bounded in time](docs/decisions/0002-bounded-gaps.md)
3. [Contradictions are treated as missing](docs/decisions/0003-contradictions.md)
4. [One reading of every payload](docs/decisions/0004-strict-contract.md)
5. [The warehouse version rebuilds everything](docs/decisions/0005-warehouse.md)

Built with AI coding agents working to the rules in [AGENTS.md](AGENTS.md). All data is synthetic.
