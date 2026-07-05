# Part 1

## API Reference

The service listens on `:8080`. All requests and responses are JSON. Writes are asynchronous (CQRS): submitting a transaction returns `202 Accepted` immediately, and the transaction worker applies or rejects it shortly after — check the balance or history endpoints to see the settled result.

### Create a user

`POST /users` — registers a player wallet with an initial balance (must be ≥ 0). Returns `201 Created`, or `422` for invalid input.

```bash
curl -X POST localhost:8080/users \
  -H 'Content-Type: application/json' \
  -d '{"balance": 100}'
```

```json
{ "id": "player-1", "balance": 100 }
```

### Submit a transaction

`POST /users/{id}/transactions` — publishes a balance change event (positive = credit, negative = debit). Returns `202 Accepted` once the event is durably enqueued; a debit that would push the balance negative is still accepted here but will be **rejected at apply time** and recorded in the history with `"status": "rejected"`. Returns `404` for an unknown user.

```bash
curl -X POST localhost:8080/users/player-1/transactions \
  -H 'Content-Type: application/json' \
  -d '{"amount": -30}'
```

```json
{ "status": "accepted", "user_id": "player-1", "amount": -30 }
```

### Get current balance

`GET /users/{id}/balance` — reads from the cache-backed read model (falls back to the repository on a cache miss). Returns `404` for an unknown user.

```bash
curl localhost:8080/users/player-1/balance
```

```json
{ "user_id": "player-1", "balance": 70 }
```

### Get recent transaction history

`GET /users/{id}/transactions` — returns the 20 most recent transactions, newest first, including rejected ones (the audit trail). An unknown or transaction-less user returns an empty list.

```bash
curl localhost:8080/users/player-1/transactions
```

```json
{
    "user_id": "player-1",
    "transactions": [
        {
            "id": "player-1:p1:o1",
            "user_id": "player-1",
            "amount": -500,
            "status": "rejected",
            "created_at": "2026-07-05T19:00:42Z"
        },
        {
            "id": "player-1:p1:o0",
            "user_id": "player-1",
            "amount": -30,
            "status": "applied",
            "created_at": "2026-07-05T19:00:42Z"
        }
    ]
}
```

## Notes

- Because writes settle asynchronously, a `GET /balance` fired immediately after a `202` may briefly return the pre-transaction value — that's the eventual-consistency trade-off of the read/write split, typically resolved within one poll interval (50 ms).

- AI usage disclosure: I used an AI assistant as an API document generator and a pair-programming tool during this assessment — for scaffolding repetitive patterns (in-memory repositories, cache), analyzing my test coverage, and reviewing my draft for concurrency bugs, which surfaced a committed-offset reset bug in the queue and a produce-side race in ModifyBalance that I then fixed by making the worker the single authoritative writer. I made and can defend every design decision, and verified all code with go vet and go test -race.
