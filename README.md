# sync-tra

Keeps customers and contacts the same in Salesforce and our portal. When both sides
edit the same field, the latest edit wins.

## What works today

- **Engine** (`src/engine.ts`): takes one event, compares each field with the stored
  value, and decides what to send where.
- **Outbox writer** (`src/outbox.ts`): merges edits per record, sends up to 200 records
  per request, and retries failures.
- **Stubs** (`src/stubs/system-stub.ts`): stand in for Salesforce and the portal. They can
  simulate outages, refused fields, lost replies and automation.

Not built yet: webhook receiver, SQS, Redis, the shared Salesforce rate limit, comparison
jobs, silence alerts and the real connectors.

## Run it

Needs Node 22 and Docker.

```sh
npm install
docker compose up -d
npm test          # empties the tables in sync_test
npm run typecheck
```

Tests use `postgres://postgres@localhost:5432/sync_test`. Set `TEST_DATABASE_URL` to change
it. To create the tables in another database, run `DATABASE_URL=... npm run migrate`.

## Rules worth knowing

- Edit times come from the event, never from when it arrived, so order does not matter.
- `sent_write` is saved before each request. It is how we recognise our own writes when
  they come back. Removing that check lets old values undo newer edits.
- If we wrote to a side around the time of an edit there, we send the winner to both sides,
  because our write may have landed on top of the edit.
- `RecordBusyError` means another worker has the record. Put the event back and retry.
- Connectors must time out well within 60 seconds, when a record's lock expires.
