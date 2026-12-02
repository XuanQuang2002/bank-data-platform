# 0001: Balance comes from the latest transaction row

Status: Accepted (Issue #16)

## Context

`POST /transfers` must reject a transfer when the sender does not have enough money.
Berka has no balance column on `account`. Each `trans` row carries a running `balance`
(the account balance right after that transaction).

We checked whether "sum of all amounts" gives the same answer: it matches Berka's own
latest `balance` for only 631 of 4,500 accounts, so the dataset's amounts and balances
do not reconcile.

## Decision

1. An account's balance is the `balance` of its newest `trans` row
   (`order by date desc, trans_id desc`), served by the index `trans_account_date_idx`.
2. A transfer writes two rows in one database transaction, each with a new running balance:
   - debit: `type = 'VYDAJ'`, `operation = 'PREVOD NA UCET'`, `account` = receiver id
   - credit: `type = 'PRIJEM'`, `operation = 'PREVOD Z UCTU'`, `account` = sender id
   - `bank` is null on both rows, meaning the partner account is in our bank
     (every original Berka transfer goes to another bank, so no code exists for ours).
3. Before reading balances, both account rows are locked with `select ... for update`,
   always in `account_id` order, so concurrent transfers cannot overspend
   and cannot deadlock.

## Consequences

- Balances stay consistent with Berka's own numbers; the lookup is a single index read.
- Rows inserted by the replayer copy 1990s balances, so accounts it touched show a stale
  balance. Acceptable for a demo; the replayer could compute running balances later.
- Every writer must follow the same rule (lock, read latest balance, insert). A writer
  that skips the lock can break the running balance.

## Alternatives not chosen

- Sum of amounts: disagrees with the dataset for 3,869 accounts.
- A `balance` column on `account`: the common core-banking design and the fastest read,
  but a second source of truth that the loader and replayer would also have to update.
