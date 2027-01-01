# Working on this repository

## The rule that matters most

A wrong balance must never be marked `verified`. If a change makes that possible, it is wrong, however much faster or simpler it is. When in doubt, mark the balance `suspect`.

## Before you finish

Run `make check`. For changes to `ledger.py` or `contract.py`, also:

1. Raise `SEEDS` in `tests/test_invariants.py` to a few hundred and run the tests once. Rare combinations of faults don't always appear in 25 seeds.
2. Break the line you changed on purpose, and confirm that a test fails. If none does, add one.
3. Run `make bench`, and update the README if the figures have moved.

## Constraints

- No runtime dependencies.
- Bronze is append-only. Silver and gold must be reproducible from it with `rebuild()`.
- Results must not depend on the order in which messages arrive.
- The simulator computes its reference without importing pipeline logic. Keep it that way, or the tests will only compare the code with itself.
- Record a change to the producer contract in `docs/decisions/`.
