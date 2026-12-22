# ADR-0012: Double-entry ledger with derived balances

- **Status:** Accepted
- **Date:** 2026-12-22

How it is built is in [docs/ledger.md](../ledger.md).

## Context

The ledger is where money is kept, so it is where a mistake costs the most. It has to answer, at any moment and years later:

- how much does each account have, and how do we know it is right
- where did every cent come from and where did it go
- is any money missing or created

It also has to behave under the conditions of the sagas: the same event delivered twice, two transfers on the same account at the same time, a credit that fails after the debit went through.

## Decision

Keep a **double-entry ledger**, where balances are **derived** from immutable entries, which are the only source of truth.

**Entries.** Every movement is a *journal entry* made of two or more *postings*, each a debit or a credit of one account. A debit takes money out of the balance of an account and a credit puts it in, so the balance is credits minus debits. The postings of an entry sum to zero in each currency, which means the debits equal the credits and money is never created or destroyed by a write. The rule is enforced by the application and checked again by the database, because a bug must not be able to unbalance the books.

**Money.** Amounts are `int64` in minor units (cents), as everywhere else. Never a floating-point number.

**Accounts.** Customer accounts, and system accounts. Among them is one **transit account** per currency, `transit:<currency>`. It holds money between the debit of the source and the credit of the destination, so that each step of the saga is a balanced entry of its own:

```
AccountDebited:   debit  source       1500
                  credit transit      1500

AccountCredited:  debit  transit      1500
                  credit destination  1500
```

At rest the balance of the transit account is zero, and the debits and credits of the whole ledger are equal. Both are checked by a reconciliation job.

**Balance.** The balance of an account is the sum of its credits minus the sum of its debits. For a customer account it is also kept in a column, `accounts.balance`, as a cache, so a debit reads one row and not the whole history. A trigger writes it in the transaction of the posting, and the reconciliation job compares it with the sum. It is never the source of truth and never set directly. A system account is not cached and its balance is read from the postings, through a view: every transfer posts to the transit account, so a balance on its row would make the transfers of a currency wait for each other. See [Storage](../ledger.md#storage).

**Immutability.** Entries are never updated or deleted. A mistake, or the compensation of a saga, is a new *reversing entry* that mirrors the old one, so the history shows both. The reversal of a debit after a failed credit is such an entry (`DebitReversed`).

**Idempotency.** Each entry is identified by the saga and the step that produced it, with a unique constraint. A redelivered event finds its entry already there and posts nothing ([ADR-0008](0008-idempotent-consumers-with-inbox-table.md)).

**Concurrency.** A debit takes a row lock on the account (`SELECT … FOR UPDATE`), checks that the balance covers it, and inserts the postings, in one transaction. Each step of a transfer locks the row of its transfer and then at most one account, so two transfers in opposite directions cannot deadlock. An operation that locks more than one account must take the locks in ascending `account_id` order. A customer account never goes negative.

## Alternatives considered

- **A balance column updated on each movement** (`UPDATE accounts SET balance = balance - 1500`). Simple and fast to read, and the usual way to lose money: nothing says why the balance is what it is, a bug leaves it silently wrong, and a correction rewrites history. It also needs the same locking, with no audit trail to show for it.
- **Single-entry ledger** (one signed row per movement). Keeps the history, but a movement has one side only, so money that leaves one account and never arrives at another is invisible. The zero-sum check is what makes a missing cent detectable.
- **Event sourcing of the accounts.** The same properties, with the state rebuilt from events. It adds a projection and a snapshot mechanism for a problem that SQL aggregates already solve here.
- **An existing ledger (TigerBeetle, Formance).** Faster and proven. Rejected because the point of the project is to show the model and its failure modes, and because it would put a second database between the saga and the money.

## Consequences

- **Reads cost more than a column read.** The balance of a system account is an aggregate, and the statement is a query over postings, indexed by account. For customer accounts the cached balance avoids that, at the price of one more thing to reconcile.
- **Writes are serialised per account.** The row lock is what makes the balance check safe, and it is also the limit of how fast one account can move. Different accounts do not wait for each other.
- **Nothing is ever corrected in place.** Support operations are entries too, and the ledger keeps what happened and what was done about it.
- **The invariants can be tested and monitored.** Every entry sums to zero, the global sum is zero, the transit account is zero when no saga is running. They are properties checked in tests and in production, not conventions.
- **The ledger has to know about both sides of a transfer.** The debit and the credit are two separate entries in two separate transactions, so between them the money is in the transit account. A transfer stuck there is visible and recoverable.
