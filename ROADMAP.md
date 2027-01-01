# Roadmap

Ideas in order of expected value. None of them is built yet. Each one says how we would know that it worked.

1. **Narrow the suspicion.** In the demo, 982 balances are marked suspect and 75 are wrong, because one lost message casts doubt on every SKU in the store. Numbering messages per SKU group, or sending a daily list of SKUs that changed, would limit the effect.
   *Done when:* far fewer balances are suspect, and there are still no silent errors.
2. **Update without rereading history.** An update reads each affected store's full history, so it slows down as data grows. Keep the current version of each event, and the open gaps, in tables of their own.
   *Done when:* the time for a daily update stays flat between 60 and 600 days of history.
3. **Ask for what is missing.** The ledger knows which sequence numbers it lacks. It could produce a resend request for each store.
   *Done when:* a simulated store that answers requests ends with every balance verified.
4. **Notice silent stores.** A store that never sends anything is invisible today. Add a list of expected stores.
   *Done when:* a store that is missing from the start is reported on the first day.
5. **Detect altered messages.** One well-formed but false message can't be recognised without help from the producer. Add an optional checksum to the contract.
   *Done when:* the simulator can deliver only the false copy, and it causes no silent errors.
6. **Update the warehouse incrementally.** It rebuilds everything on each run, which takes 2 seconds for 400,000 messages. Rebuild only the stores that received something new.
   *Done when:* a daily run on 40 million messages takes under a minute and gives the same result as a full one.
7. **Search for failures harder.** Let a property-testing tool such as Hypothesis generate fault sequences and shrink each failure to a minimal case.
   *Done when:* it finds every deliberately introduced bug that the fixed seeds find.
