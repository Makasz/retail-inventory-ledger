# 4. One reading of every payload

**Context.** A single message could stop the pipeline for every store. A quantity of 10²⁰, half of a surrogate pair in a SKU, deeply nested brackets or a 5,000-digit number each raised an error that wasn't a contract violation. The batch rolled back, and the next run failed on the same message. Other payloads were accepted but ambiguous: a repeated field, `NaN`, or a date such as `2026-1-5`.

**Decision.** Accept a payload only if every reasonable parser would read it the same way. Integers fit in 32 bits, timestamps are fully padded and fall in this century, field names don't repeat, and text can be stored as UTF-8. Anything else goes to quarantine and leaves a gap, like any other lost message.

**Consequences**

- No payload can block other stores.
- The rules are simple enough to write again in SQL, so another engine can apply the same contract.
- A producer that sends unpadded dates is now rejected. None of the simulated stores does.
