# 2. Gaps are bounded in time

**Context.** Each store numbers its messages, so a missing number proves that a message was lost. Marking the store's whole history as suspect would be safe but useless. We need to know which balances the lost message could have changed.

**Decision.** A lost message was emitted between its neighbours. It can therefore affect nothing before the day of the previous message, and nothing once stock is counted at or after the next one. A store closes each day with a `day_close` message, so losing the last messages of a day is also detectable.

**Consequences**

- A correction must be emitted on the day of the event it corrects. Otherwise a lost correction could have changed any earlier day, and the lower bound would be false. Messages that break this rule are quarantined, which makes them gaps too.
- `day_close` must be the last message of its day.
- Later corrections, such as those made by head office, would need a separate numbered stream.
