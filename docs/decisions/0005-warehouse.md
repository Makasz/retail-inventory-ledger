# 5. The warehouse version rebuilds everything

**Context.** The SQLite version settles the rules, but a retailer with many stores would run them on a warehouse. Two implementations can drift apart, and a warehouse gives up guarantees that SQLite provides.

**Decision**

- PostgreSQL holds the inbox. Debezium reads its log into Redpanda, and ClickHouse consumes from there. dbt builds silver and gold.
- Every dbt run rebuilds all tables from bronze.
- The SQLite version stays as the reference. A check sends the same messages through both and compares every row.

**Why rebuild everything.** A late message can change any earlier day, and a contradiction can withdraw an event that was already counted. SQLite needs careful bookkeeping to update only what changed. ClickHouse rebuilds 400,000 messages in 2 seconds, so the bookkeeping would add risk and save nothing. Once a full run takes longer than the business can wait, rebuild by store, because stores don't affect each other.

**What is lost without a transaction across tables**

- dbt replaces one table at a time. For a moment, `gaps` can be newer than `daily_inventory`. A balance and its status are columns of the same row, so they can't disagree.
- Data tests run after a table is replaced. A failure raises an alarm but doesn't undo the change. Publishing only tested tables would need a second database and a switch at the end.
- Change capture delivers at least once. Rows are identified by batch and position, so a repeat changes nothing. The check delivers everything twice to prove it.

**Consequences**

- Each rule exists twice, in Python and in SQL. The comparison makes that affordable.
- The full setup needs four containers and about 1.5 GB of memory. The SQLite version still runs anywhere.
