# 0002: Idempotency keys for transfers

Status: Accepted (Issue #17)

## Context

A client that sends `POST /transfers` and loses the connection cannot know whether the
transfer happened. If it retries, the customer could be charged twice. The client needs
a way to retry safely.

## Decision

1. `POST /transfers` requires an `Idempotency-Key` header, a unique value the client
   creates once per payment (usually a UUID). A missing header is 422.
2. Keys are stored in `berka.idempotency_keys` with a SHA-256 hash of the request body
   and the response that was returned. `key` is the primary key, so Postgres, not Python,
   guarantees a key is used once.
3. The key is inserted first, in the same database transaction as the transfer rows:
   - new key: do the transfer, save the response, commit both together;
   - same key, same body: return the saved response and post nothing;
   - same key, different body: 422, the client reused a key for another payment.
4. A failed transfer (404, 409) rolls back the key too, so the client can fix the problem
   and retry with the same key.
5. Two identical requests at the same moment need no extra code: the second insert waits
   on the primary key until the first transaction commits, then sees the key and replays.

## Consequences

- Retrying is always safe, and one test can prove it by sending the same request twice.
- Keys are kept forever for now. Production systems delete them after a set time
  (Stripe keeps them 24 hours); that needs a cleanup job, added when it is needed.
- Keys are global, not per customer, because the API has no authentication yet.

## Alternatives not chosen

- Detect duplicates by comparing amount, accounts and time: two real, identical payments
  (paying the same bill twice) would be wrongly blocked.
- Keep keys in Redis: fast, but not in the same transaction as the transfer, so a crash
  between the two writes could post without saving the key.