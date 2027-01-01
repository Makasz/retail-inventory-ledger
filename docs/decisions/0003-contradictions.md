# 3. Contradictions are treated as missing

**Context.** Two different payloads sometimes claim the same store and sequence number. Keeping the first or the last makes the result depend on arrival order, and picks a winner without evidence.

**Decision.** Trust neither. Both stay in silver as evidence, and the sequence number counts as missing.

**Consequences**

- The result doesn't depend on arrival order, so an incremental update can be compared exactly with a rebuild.
- One bad copy can turn a correct balance into a suspect one. A visible false alarm is cheaper than a silent error.
