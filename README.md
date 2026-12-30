# sync-tra

Keeps customers and contacts the same in Salesforce and our portal. When both sides
edit the same field, the latest edit wins.

```
webhooks -> receiver -> SQS (one queue per side) -> worker -> Postgres -> worker -> other side
```

Salesforce and the portal are stubs for now. Not built yet: the real connectors, the
first load of existing data, and archiving old history.


## See it work

```
npm install
npm run demo
```

Needs Node 22 and Docker. Starts the whole stack next to your normal one, with its own ports and data, then opens
http://localhost:4400. Pick a case and watch the queues, the engine and both systems:

- the same event twice
- an older event after a newer one
- our own change coming back from Salesforce
- a restart while Salesforce is down, with calls waiting

The cap is 1 call a second so the wait is visible. `DEMO_CAP=5 npm run demo` sets another one.
Ctrl+C stops the demo and deletes its data.

## Run it

Needs Docker, and Node 22 for the tests.

```sh
docker compose up -d --build     # add --scale worker=3 for more workers

# A sales edit in Salesforce, then the same contact in the portal a few seconds later
curl -X POST localhost:4001/edit/contact/c1 -H 'content-type: application/json' \
  -d '{"fullName":"Asha Rao","customerId":"a1","city":"Pune"}'
curl localhost:4002/records/contact/c1
```

The portal stub is on 4002 and takes the same requests. Create records in Salesforce
first, because that is where IDs come from. To simulate an outage, POST `{"down":true}`
to `/down` on a stub.

```sh
npm install
docker compose up -d --wait postgres redis localstack
npm test
npm run typecheck
```

## Events that need a person

Unknown customer statuses, and events that failed 10 times, go to a review list.

```sh
docker compose exec worker npm run review                # list
docker compose exec worker npm run review retry 12       # after fixing the cause
docker compose exec worker npm run review dismiss 12
```

The five customer statuses are examples. To change them, edit `CUSTOMER_STATUSES`, restart the workers, then retry.
A retried event keeps its original edit time, so it never replaces a newer edit.

## Finding missed edits

- **Catch-up:** runs when the receiver starts, when it could not queue events for over
  2 minutes, and when a system comes back from an outage. It compares only what changed
  since then, and always repairs.
- **Nightly:** compares everything at `NIGHTLY_HOUR` in `BUSINESS_TIME_ZONE`, 2 am by
  default. It only reports until you set `NIGHTLY_MODE=repair`.

```sh
docker compose exec worker npm run compare        # recent runs and what the last one found
docker compose exec worker npm run compare now    # start a full comparison
```

To see it work, POST `{"muted":true}` to `/mute` on a stub, make an edit, unmute, and run
a comparison with `NIGHTLY_MODE=repair docker compose up -d`.

A repair knows when the record last changed, but not when each field did. If both sides
changed one field, the later record wins and the report calls it a `conflict`.

## Webhooks

`POST /webhooks/salesforce` or `/webhooks/portal`, with one event or a list of up to 200.

- `x-sync-timestamp`: current time in milliseconds. Refused when over 5 minutes off.
- `x-sync-signature`: HMAC-SHA256 of `<timestamp>.<raw body>` in hex.
- `202`: queued. Check `rejected` for events that were not valid.
- `400`: nothing was valid. Do not retry. Retry any other error.
- Send `{"type":"test"}` every 5 minutes, so silence means something is broken.

Secrets are comma separated, so a new one can be added before the old one is removed.

## Rules worth knowing

- Edit times come from the event, never from when it arrived, so order does not matter.
- `sent_write` is saved before each request. It is how we recognise our own writes when
  they come back. Removing that check lets old values undo newer edits.
- If we wrote to a side around the time of an edit there, we send the winner to both sides,
  because our write may have landed on top of the edit.
- Edits are sent right away. While one request runs, new edits collect for the next one,
  so batches grow with load. `SALESFORCE_SEND_WAIT_MS` adds a wait if quota gets tight.
- A portal event for a record Salesforce never sent us is retried, then goes to review.
- A connector must list records in plain character order of their ID, and return null for
  empty fields. A field that is left out is treated as hidden, not as empty.
- `SALESFORCE_REQUESTS_PER_SECOND` (85) is never exceeded in any one-second stretch, across
  all workers. After an outage or a "too fast" reply we slow down and climb back in a minute.
- After an outage, nothing is sent until a catch-up has read what changed on that side.
- Events and confirmed writes are deleted after 90 days. `change_log` is kept.
- Redis only saves work. Everything stays correct without it.
- Connectors must time out well within 60 seconds, when a record's lock expires.
- Give workers up to 60 seconds to stop. Killing one early delays its events by a minute.
- Alerts are log lines with an `alert` key. Point your log alarms at them.
