# Kafka to Elasticsearch
Reads what is new in a Kafka topic every five minutes and indexes each message as a document in Elasticsearch or OpenSearch.

`start` → `read` (kafka, mode `consume`) → `shape` (js) → `index`
(elasticsearch, mode `bulk`) → `end`.

## Objects

- Pipeline `kafka-to-elasticsearch`
- Schedule `kafka-to-elasticsearch-5m`: every five minutes, no new Run
  while the last one has not ended. Apply it last, or leave it out.

## Credentials to ask the user for

| Name | Kind | Keys |
|---|---|---|
| `kafka` | static | `username`, `password`, and `brokers`: the brokers the login is for, each `host:port`; `ca` for a private certificate authority |
| `search` | static | `username` and `password`, or `apiKey`; and `hosts`: the server the login is for, `host:port`; `ca` for a private certificate authority |

## What to change

- `read`: `brokers`, `topic`, `sasl`, and `group`, which must be a consumer
  group that nothing else uses.
- `shape`: nothing, when the messages' values are JSON objects. A value
  that is not an object is left out.
- `index`: `url` and `index`. The index is made by the first document when
  the server allows that; make it first to choose its mapping.

## Run it

`apply_pipeline`, `start_run` with no params, `wait_for_run`. `run_samples`
on `shape` shows documents; the log of `index` counts them. Then
`apply_schedule`.

## Limits

- A Run reads up to the end the topic had when it started, at most
  `maxMessages`, and ends. The delay is the Schedule's five minutes plus
  the Run.
- Delivery is at least once. The document's `_id` is the message's topic,
  partition and offset, so a message read twice replaces its own document.
- **The group's offsets move on when `read` is done, not when the Run
  is.** If `index` fails after that, those messages are not read again:
  move the group back by hand, as the `kafka` rill's docs say.
- A message whose value is not valid JSON fails `read`.

## Tested

Run end to end by `TestRecipes` in `test/localup`: on a local cluster, against a
real Kafka and Elasticsearch, with the documents read back and a second Run
that reads nothing. Not covered there: the logins and TLS, which the servers
of the test do not have, and the Schedule.
