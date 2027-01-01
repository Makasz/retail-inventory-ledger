# 1. SQLite instead of a distributed stack

*Later: [decision 5](0005-warehouse.md) adds a warehouse version. This one remains the reference.*

**Context.** A production version would probably use change data capture, a message broker and a warehouse. The difficult part here is the correctness logic, and none of those tools supplies it.

**Decision.** Use Python's standard library and SQLite. Anyone can clone the repository and check its claims in seconds.

**Consequences**

- Silver, gold and the progress marker are updated in one transaction, which makes crash recovery simple. A warehouse without multi-table transactions would need versioned writes that are published at the end.
- There is one writer. Each store is computed independently, so partitioning by store is the natural way to scale out.
- Version resolution is plain SQL with window functions and should port with few changes. The daily balance is a Python loop and would need rewriting.
