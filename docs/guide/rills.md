# Rills

A rill is a ready-made node: a container image whose label tells Runnel
what it is (its name, version, ports, config and docs). Once a version is
installed, a Pipeline names it instead of an image:

```yaml
nodes:
  - id: gen
    rill: random@0.1.1
    config: {mode: lines, count: 1000}
  - id: drop
    rill: devnull@0.1.0
edges:
  - {from: gen, to: drop}
```

Contents:

- [The label](#the-label)
- [Writing your own](#writing-your-own)
- [Registries, scan, install, remove](#registries-scan-install-remove)
- [Versions and updating Pipelines](#versions-and-updating-pipelines)
- [Private registries and pull secrets](#private-registries-and-pull-secrets)
- [The starter set](#the-starter-set)

## The label

The image carries its descriptor, compact JSON, in the label
`stream.runnel.descriptor`. Runnel reads the label from the image config;
it never pulls or runs an image to learn what it is.

| Field | | |
|---|---|---|
| `name` | DNS label, at most 63 characters | the rill's name; absent: the repository's last path element |
| `version` | semver, `1.2.3` or `v1.2.3` | shown; the version a Pipeline names is the image's tag |
| `category` | `source`, `transform` or `sink` | `extractor`, `transformer` and `loader` are still read, as the new words |
| `title`, `description` | text | a short name and one line, shown in lists |
| `docs` | Markdown, at most 64 KiB | the page the console and `get_rill` show |
| `icon` | a name from the console's icon set | optional |
| `input` | `{mediaType?}` | absent for a source |
| `outputs` | names, or `{name, mediaType}` | absent: one port, `output` |
| `dynamicOutputs` | bool | the program claims ports at run time (`router`) |
| `recovery` | `replay`, `checkpoint` or `atomic` | the default recovery mode of a node |
| `parallel` | a parallel block | the default; a node's own block overrides it field by field |
| `needs` | `[{kind: gcp\|aws\|static, name?, optional?, scopes?, permissions?}]` | the credentials it uses |
| `network` | bool | true when it calls out of the cluster |
| `sharedMemory` | bool | true when it needs shared memory (`/dev/shm`) beyond the usual 64 MiB |
| `configSchema` | JSON Schema | what `config` takes |

The whole label may be at most 256 KiB. A label that is too large, has an
unknown category, need kind or recovery mode, or badly named ports is
refused at scan and install, with a message naming the repository and
the field; other repositories of the scan go on.

### What a config schema may use

A `configSchema`, like a Pipeline's `params` schema, is compiled and
checked inside the shared operator and console, so it is held to a
subset of JSON Schema and to limits. Only these keywords may appear:

- annotations: `title`, `description`, `default`, `examples`, `$comment`,
  `deprecated`, `readOnly`, `writeOnly`, any `x-…`, and `$schema` at the
  root only (draft 2020-12);
- any value: `type`, `enum` (scalars only), `const`;
- objects: `properties`, `required`, `additionalProperties` (true, false
  or a schema), `minProperties`, `maxProperties`;
- arrays: `items` (one schema), `minItems`, `maxItems`, `uniqueItems`;
- strings: `minLength`, `maxLength`, `pattern`, `format`;
- numbers: `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`,
  `multipleOf`;
- `oneOf`, whose members may not hold another `oneOf` at the same place.

So no `$ref`, `$defs`, `allOf`, `anyOf`, `not`, `if`, `patternProperties`
and the like.

<a id="form-hints"></a>The console draws a config form from the schema.
Give every property a `title` (short, sentence case) and a one-line
`description` (what it does, the unit, the default), and a `default`
where the program has one. These annotations change only the form
(they never change what is valid):

| Hint | On | The form |
|---|---|---|
| `"x-lang": "sql"`, `"javascript"`, `"json"` | a string | a code editor (SQL, JavaScript and JSON highlighted) |
| `"x-lang": "text"` or `"format": "textarea"` | a string | a multiline text box |
| `"x-enumTitles"` | an `enum` | labels of the choices: a list parallel to `enum`, or an object of choice to label; the raw value is stored |
| `"x-key": "name"` | an array of objects | names each item by its property `name` (else "Item N") |
| `"x-sensitive": true` | any value | a password input; masked in run history |

An object with no `properties` whose `additionalProperties` is a
scalar or an enum is edited as key and value rows. `minimum` and
`maximum` are shown under a number field.

The limits:

| Limit | |
|---|---|
| size | at most 64 KiB |
| nesting | objects and arrays at most 32 deep |
| values | at most 5,000 JSON values |
| `required` | at most 100 names in one list |
| `enum` | at most 1,000 entries in one list |
| `oneOf` | at most 32 members in one list |
| numbers | every number, anywhere in the schema, at most 64 characters as written and with an exponent of at most 400 |
| names | every object member's name, anywhere in the schema (properties, keys inside `const`, `default`, `examples`), and every name in a `required` list, at most 64 bytes, each `~` and `/` counted twice |

A `pattern` is at most 256 bytes of printable ASCII, without flags such
as `(?i)`, named groups, `\p` classes or escapes above `\x7f`, and must
not compile to too large a program. A schema whose parts together would
cost too much to check (too heavy) is refused too.

A label whose schema is outside the subset or over a limit is refused at
scan and install, with the keyword or the limit named (`configSchema:
schema has a required list of more than 100 names`). A Rill written
around the console with such a schema fails each Run that uses it at
start, and its Pipelines are invalid, naming the same limit. A Pipeline
whose `params` schema is outside the subset or over a limit is invalid
(`the pipeline's params schema is over a limit: …` or `… is invalid: …`),
and its Runs fail at start.

Run params have the limits of a config: at most 256 KiB, objects and
arrays at most 32 deep, at most 10,000 values, keys at most 256 bytes, and
numbers at most 64 bytes with an exponent at most 400. The console
refuses a start whose params are over one with 400 and the limit named
(`params nest objects and arrays more than 32 deep`), and writes no Run;
a Run written another way fails at start naming the same limit. A node's
config after params are rendered into it may be at most 512 KiB, 48 deep
and 20,000 values; params too large to check against their schema, or a
rendered config too large to check against its rill's, fail the Run at
start. "Too large to check" is the budget of a check: its estimated memory
(more for a schema with many `oneOf` members), the patterns' work, and
number comparisons (the numbers of the document times the number entries
of `enum` and `const`, the bounds and `uniqueItems` one number can face, at
most 50,000: a 10-entry number enum takes 5,000 numbers).

## Writing your own

A rill is any program packaged as an image with the label. The program
reads its config from `/runnel/config.json` (the node's `config`), rows on
stdin, and writes rows on stdout; a sink writes nothing, a source reads
nothing. Logs go to stderr. The starter rills under `rills/` in the
repository are small examples in Go (and one in Python): see
`rills/README.md`.

1. Write `descriptor.json` next to the program, with at least `name`,
   `version`, `category`, `title`, `description` and `docs`.
2. Build the image with the descriptor as its label:

   ```sh
   docker build -t registry.example.com/team/shaper:1.0.0 \
     --label stream.runnel.descriptor="$(jq -c . descriptor.json)" .
   docker push registry.example.com/team/shaper:1.0.0
   ```

   Inside this repository, `go run ./rills/label rills/<name>` checks a
   descriptor and prints the label's value, and `make rills` builds every
   starter rill this way.
3. Tag each release with its version, `1.0.0` or `v1.0.0`. Scans keep only
   semver tags (a pre-release such as `1.1.0-rc.1` included, build metadata
   ignored); `latest` and other tags are skipped.

To release a new version, raise `version`, build and push under the new
tag, scan and install it.

### Side effects and `RUNNEL_WORK_ID`

A program can run more than once in one Run: its pod is lost, or it fails
and is started again. Its output still counts once, but what it did outside
(rows loaded, a message sent) is not undone. To recognise a repeat, key the
effect on the environment variable `RUNNEL_WORK_ID`: a program started again
for the same work gets the same value, and different work gets another.

| Node | `RUNNEL_WORK_ID` |
|---|---|
| `recovery: replay` or `atomic` | `<Run UID>_<node id>` |
| parallel, `process: batch` | `<Run UID>_<node id>_b<start>`: one value per batch; `start` is the offset in the node's input at which the batch begins |
| parallel, `process: worker` | absent: one process serves many batches |
| `recovery: checkpoint` | absent: a restarted program's input may begin at its last checkpoint, so it is not the same input |

It consists of letters, digits, `-` and `_`. Treat it as one opaque string.
Treat empty as absent, and expect it to be absent: it also is when the
installation's operator or shim is older than the variable. Without it, say
in the rill's docs that a restart can repeat the effect; do not make a key
from something else. `RUNNEL_RUN_UID` and `RUNNEL_NODE_ID` are set as well,
for logs and labels. **They are not a key**: all batches of a parallel node
share them, so with them the second batch would look like a repeat of the
first, and its rows would be lost.

What it does not do:

- **A new Run is new work.** Starting the Pipeline again, or a queue's next
  attempt at an item, gives a new value. For a key that outlives a Run, pass
  one in the params.
- **It names the input, not one effect.** The same value means the same
  input only once the program has read it to the end. A program that acts
  earlier, or more than once, must add a part of its own that a repeat makes
  the same way, such as the number of the record.
- **The same input is not always the same effect.** A source has no input,
  and what it reads outside may have changed since the first try.
- **The target must remember the keys**, for example as a job ID or in a
  column with a unique constraint. Where it cannot, a repeat goes unnoticed.
- **Two pods can hold one value at the same time**, for a short while, when
  a lost one is still running. The target must decide which came first; a
  check followed by a write is not enough.

## Registries, scan, install, remove

A RillRegistry (cluster-scoped) is a place rills are found: a `url`, a
host and an optional path prefix such as `ghcr.io/runnel-stream`. Its url
never changes: add another registry instead. `repositories` lists the
repositories to scan, for a registry that cannot list them (ghcr.io
refuses its catalog to anonymous callers); empty, the scan reads the
registry's catalog. `hidden` lists repositories the scan skips.

The console reads a registry over HTTPS only, even at a private address
such as `10.0.0.5:5000` or a `.local` name, unless the registry was added
with `insecure: true`: then it is read over plain HTTP, its credentials
included. Set `insecure` only for a registry on a network you trust; like
the url it is set when the registry is added and never changes. It covers
the console's reads only: the container runtime of your nodes (containerd)
pulls over HTTPS too, and must be configured separately for a plain-HTTP
registry (a `hosts.toml` under `/etc/containerd/certs.d`). The operator's
`--registry-allow-host` list, when set, holds for rills as well: a Run of a
rill whose registry host is not on it fails, naming the host.

- **Scan** reads each repository's newest semver tag (every semver tag with
  `allTags`) and returns the candidates: name, version, category, size,
  whether `network`, and `installed` or the problem that keeps it from
  being a rill. It takes at most 2 minutes.
- **Install** a candidate (`registry`, `repository`, `tag`): the tag is
  resolved to its digest, and the Rill object of that name gets the
  version with its pinned image, entrypoint, cmd and descriptor. Every
  environment can use it. Installing it again changes nothing; installing
  a tag that now points at another digest is refused.
- **Remove** a version: refused while a Pipeline names it, in any
  environment's Bundle or as a Pipeline object in the cluster, listing
  those Pipelines as `<namespace>/<pipeline>`.

All of it goes through the console's API (`api/registries`, `api/rills`;
see [the console guide](console.md#rills-and-registries)) or the MCP tools
`list_registries`, `scan_registry`, `list_rills`, `get_rill`,
`install_rill` and `remove_rill_version` (see [Coding
agents](agents.md#the-tools)). Anyone who can use the console may do all
of it; every install, removal, registry change and scan is written to the
console's audit log.

## Versions and updating Pipelines

A Pipeline names an exact version, `name@1.2.0`: no ranges, no `latest`.
An installed version never changes, and installing a newer one moves
nothing: Pipelines keep the version they name until you change it, and a
Run freezes the pinned image and descriptor when it starts, so a Run in
progress is never touched by an install or a removal.

To move a Pipeline to a new version: install the version, change `rill:`
in the Pipeline (apply it again), and start new Runs. When no Pipeline
names the old version any more, remove it.

A Pipeline that names a version that is not installed, or was removed
after it was applied, is invalid (`node "x": rill name@1.0.0 is not
installed`), and a Run of it fails at start with the same message.

A rill node may still set `command`, `args`, `outputs`, `recovery`,
`parallel` or `sharedMemory` itself; what the node sets wins over the
descriptor, exactly as for an image.

<a id="shared-memory"></a>`sharedMemory: true`, on the descriptor or on a node (the node's value
wins, `false` included, and a node with a plain image can set it too),
mounts a memory volume at `/dev/shm`. What a program puts there counts
against the node's memory limit: set one in `resources` that covers it.
Without a memory limit only the machine's memory bounds `/dev/shm`. In a
parallel node with a process per batch, segments that a killed process
leaves in `/dev/shm` stay for the next batches and count against the memory
limit. A node
with a plain image that sets `command`, `outputs` and `recovery` (or
`parallel`) itself must set `sharedMemory` itself too: Runnel does not look
its image up then, so it does not read the label.

A console older than this field drops it from the rills it installs, so
upgrade Runnel before you install a rill that needs it. A version installed
before the upgrade keeps lacking it: remove it and install it again, or set
`sharedMemory: true` on the node.

## Private registries and pull secrets

For a private registry, give the registry its credentials: `PUT
api/registries/{name}/credentials` with `{dockerconfigjson}`, the text of
a Docker `config.json` with `auths` for the registry's host. Runnel stores
it as the Secret `<name>-pull` in the namespace `runnel-registries` and
never returns it. Scan and install read it back (the one Secret the
console reads), and refuse credentials written for another host.

The operator copies the Secret into each environment namespace that runs
one of the registry's rills, as `runnel-pull-<registry>`, and the pods of
rill nodes list it in `imagePullSecrets`. A Run freezes which copy it
uses along with the image.

## The starter set

`runnel install` writes the RillRegistry `starter` (`url:
ghcr.io/runnel-stream`, `repositories:` the starter rills) and
installs the basics, at the versions that `runnel` CLI was built with. The
others are listed in the registry: scan `starter` and install the ones you
want. When the registry cannot be reached, the install still succeeds and
prints `starter rills not installed: <reason>; run 'runnel install' again
later or install them from the console`. `runnel install --no-rills`
writes no registry and installs nothing.

The basics:

| Rill | Category | |
|---|---|---|
| `router` | transform | each row to the first route whose JavaScript filter is true |
| `devnull` | sink | reads its input and discards it |
| `random` | source | random bytes or lines, a count of them or until stopped |
| `inline` | source | a value from its config, once or repeated |
| `mock` | source | given or generated rows; can fail on purpose |

Transforms and connectors:

| Rill | Category | |
|---|---|---|
| `js` | transform | a JavaScript function over each row, or over batches of lines; reads, writes and lists GCS and S3 objects with the node's credentials |
| `python` | transform | a Python script on the input, pip packages from the config; reads and writes GCS and S3 with the node's credentials |
| `shell` | transform | a bash or sh script on the input, with curl, jq, awk, git and more; can use the node's credentials |
| `pytorch` | transform | a PyTorch program on a GPU or CPU, its checkpoints kept in GCS or S3 (see [PyTorch](#pytorch)) |
| `filter` | transform | the rows for which a JavaScript expression is true; the others are dropped |
| `dedupe` | transform | each row only the first time its key is seen, within one Run |
| `json-map` | transform | output rows built from fields picked by dot paths |
| `json-split` | transform | one row for each element of an array inside each JSON value |
| `csv-json` | transform | CSV records to JSON rows |
| `json-csv` | transform | JSON rows to CSV records with a header line |
| `parquet-json` | transform | the rows of Parquet files, also several joined, to JSON objects |
| `json-parquet` | transform | JSON rows to one Parquet file with the columns the config names |
| `decompress` | transform | gzip, zlib or the first file of a zip |
| `http` | transform | an HTTP request per row, or one request; it can follow the pages of a list |
| `sql` | transform | PostgreSQL, MySQL or SQL Server: the rows of a query, a lookup per row, or rows written to a table |
| `slack` | transform | a Slack message per row, or one for the whole input; the rows pass through |
| `sftp` | transform | files of an SFTP server: one JSON row per file, their content, or the whole input to one file |
| `bigquery` | transform | BigQuery: the rows of a query, or the whole input loaded into a table by one job |
| `dbt` | transform | a dbt project from git or a bucket, run on PostgreSQL or BigQuery: one JSON row per model, test or seed |
| `kafka` | transform | Kafka: the messages of a topic up to its end, one JSON row each, or a message per row |
| `email` | transform | an email over SMTP per row, or one for the whole input, with the rows attached if you like; the rows pass through |
| `mongodb` | transform | MongoDB: the documents of a query or aggregation as rows, or rows inserted, upserted or deleted in a collection |
| `redis` | transform | Redis or Valkey: keys by a pattern or a list's items as rows, a key's value added to each row, or each row written, deleted, published or pushed |
| `elasticsearch` | transform | Elasticsearch and OpenSearch: a row per document a search finds, or a document indexed, updated or deleted per row; the rows pass through |
| `sqs` | transform | Amazon SQS: the messages of a queue until it is empty, or each input row sent as a message |
| `pubsub` | transform | Google Cloud Pub/Sub: the messages of a subscription until it has no more, or each input row published to a topic |
| `clickhouse` | transform | ClickHouse: the rows of a query, or the input rows inserted into a table in batches |
| `gcs-read` | source | the content of Google Cloud Storage objects |
| `gcs-list` | source | one JSON row per object under a prefix |
| `gcs-write` | sink | the whole input to one object |
| `s3-read` | source | the content of Amazon S3 objects |
| `s3-list` | source | one JSON row per S3 object under a prefix |
| `s3-write` | sink | the whole input to one S3 object |
| `queue-push` | sink | each row as an item of a Queue |
| `zip-list` | source | one JSON row per file of a zip on an HTTP server, by range requests |
| `zip-read` | source | the content of files of a zip on an HTTP server, by range requests |
| `face-landmarks` | transform | a video to one JSON row per frame with the faces found |
| `pose-landmarks` | transform | a video to one JSON row per frame with the people found: 33 body points each |

Worth knowing:

- `http` is a transform only. To make one request as a source would, use
  `mode: source` and still give it an incoming edge, from `inline` for
  example; it does not read that input. For an API that answers its list in
  pages, `paging` fetches them all: by the `Link` header, a next URL or
  cursor in the body, a page number or an offset.
- `sql` is a transform only, like `http`: with `mode: query` it reads no
  input but still needs an incoming edge. Its password comes from a
  `static` credential (key `password`, or `dsn` for a whole connection
  string). It checks the server's certificate by default: for a database
  with a private certificate authority, as most managed ones have, add the
  authority's PEM as the credential's key `ca`. `mode: write` commits batch
  by batch, so a node started again inserts earlier rows again: set
  `onConflict: update` or `ignore` with `keyColumns`.
- `slack` posts with a `static` credential that has one of the keys `token`
  (a bot token; the config names the `channel`) and `webhookUrl` (an incoming
  webhook). A node started again sends the messages of earlier rows again:
  `mode: summary` sends one message, after the last row. To be told when a
  Run fails use a Notifier instead ([Alerts](alerts.md)).
- `sftp` is a transform only, like `sql`: `mode: list`, and `mode: read` with
  `paths`, read no input but still need an incoming edge. It logs in with a
  `static` credential (key `password`, or `privateKey` with an optional
  `passphrase`) and only to a server whose host key it was given: put the line
  `ssh-keyscan -t ed25519 HOST` prints, once you compared its fingerprint,
  into the config's `hostKey`. `afterRead: delete` cannot be undone, and a
  node lost while it deletes loses the content: prefer `move`.
- `bigquery` is a transform only, like `sql`: `mode: query` reads no input
  but still needs an incoming edge. It takes a `gcp` credential whose service
  account has the role BigQuery Job User on the config's `project`, and Data
  Viewer or Data Editor on the datasets. A query is billed by the bytes it
  scans, any amount unless `maximumBytesBilled` is set: set it, and use
  `dryRun: true` to see what a query scans. `mode: load` loads all rows or
  none. From 0.1.1 on, with the config's `location` set, a node started again
  in its Run does not load them twice (see
  [`RUNNEL_WORK_ID`](#side-effects-and-runnel_work_id)). A new Run or a
  queue's next attempt does: there use `writeDisposition: truncate`, into a
  staging table where the rows add to others. A query is run again.
- `dbt` is a transform only and reads no input, but needs an incoming edge:
  give it one from the nodes that load what its models read. It writes the
  connection profile itself, from the config's `target`: the password, the
  server's `ca` and the token of a private git repository (`gitToken`) are
  keys of one `static` credential, and a BigQuery target takes a `gcp`
  credential (set `maximumBytesBilled`, as for `bigquery`). A node started
  again runs dbt again from the start: incremental models must bear that.
  Its rows and log can quote values of the data. Its image is large, for
  Python and dbt's packages: give the first pull time.
- `kafka` is a transform only: `mode: consume` reads no input but still needs
  an incoming edge. It ends at the end the topic had when the node started, so
  give the Pipeline a Schedule to read on, and commits the offsets of its
  `group` after all rows were written. They move on when the node is done, not
  the Pipeline: if a later node fails, a new Run does not read those messages
  again. `mode: produce` sends all rows again when the node is started again.
  The login (keys `username` and `password`) and private certificates (`ca`,
  `clientCert`, `clientKey`) come from a `static` credential, and a login
  without `tls` is refused unless `allowPlaintextSasl` is set. A credential
  with a login must have the key `brokers` too, the `host:port` of each
  broker it is for: the node refuses any other, so that whoever edits a
  Pipeline cannot have the login sent to a host of their own. `*` there
  allows any broker, with a warning in the log.
- `email` logs in to the SMTP server with a `static` credential (keys
  `username` and `password`, and `ca` for a private authority), or sends
  without one through a relay that needs no login. A credential with a login
  must have the key `hosts` too, the servers it is for (`*`: any), for the same
  reason as `kafka`'s `brokers`: without it the node fails. It needs STARTTLS or TLS unless `security: none` is
  set. `mode: each` sends nothing when the input has more than `maxMessages`
  rows (100 by default). A node started again sends the emails of earlier rows
  again, with the same `Message-ID` (made of
  [`RUNNEL_WORK_ID`](#side-effects-and-runnel_work_id)), which not every mail
  system takes for a repeat: `mode: summary` sends one email, after the last
  row. To be told when a Run fails use a Notifier instead
  ([Alerts](alerts.md)).
- `mongodb` is a transform only: `mode: find` and `aggregate` use no input but
  still need an incoming edge, and ask the server once that input has ended.
  Rows are Extended JSON both ways, so an ObjectId is `{"$oid": …}` and a date
  `{"$date": …}`; a plain text matches neither. Runnel does not keep the order
  of an object's keys: give `sort` as a list of one field each, and write a
  pipeline with a `$sort` of several fields as a text. The writing modes pass
  their rows on after each batch and use no transaction, so a node started
  again writes all rows again: use `mode: upsert` with `keyFields`, or rows
  with an `_id` and `onDuplicate: skip`. The login (keys `username` and
  `password`) and certificates (`ca`, `clientCert`, `clientKey`) come from a
  `static` credential. One with a password or a client key must have the key
  `hosts` too, for the same reason as `kafka`'s `brokers`: the `host:port` of
  **every member** of the replica set, or with `srv` the SRV name, which
  allows the servers that DNS has for it (`*`: any). The node connects to no
  other server, also when the replica set names one. A login without `tls` is
  refused unless the config has `allowPlaintextAuth: true` and the credential
  the key `allowPlaintext` with the content `true`. Only `timeoutMs` ends a
  node whose server stays connected and never answers.
- `redis` is a transform only: `mode: scan` and `mode: pop` do not use their
  input but still need an incoming edge. It works with a single Redis or
  Valkey server, not with a cluster or Sentinel. The login (key `password`,
  and `username` for an ACL user) and private certificates (`ca`,
  `clientCert`, `clientKey`) come from a `static` credential. One with a
  password or a client key must have the key `hosts` too, the `host:port` of
  each server it is for (`*`: any, with a warning in the log), for the same
  reason as `kafka`'s `brokers`. A password is sent without `tls` only if the
  config has `allowPlaintextAuth: true` and the credential has the key
  `allowPlaintext` with the text `true`, so that the author of the Pipeline
  cannot decide it alone; a credential with certificates is never used without
  `tls`. `set`, `delete`, `publish` and `push` pass the rows on. A node
  started again sets and deletes the same keys, but publishes and pushes all
  rows again; a published message reaches only the subscribers that are there.
  **Items that `mode: pop` takes are gone from the list**: they are lost if a
  later node fails, unless you still find them in this node's output, and also
  if the node itself fails, since the output of a failed attempt is thrown
  away. For work that must not be lost use a Queue or `kafka`.
- `elasticsearch` works with Elasticsearch 8 and 9 and OpenSearch 2, and is a
  transform only: `mode: search` does not use its input but needs an incoming
  edge, and starts once that input has ended. Without `limit` it reads every
  hit, however many: set `maxRows` to fail on more than you expect, and raise
  `scrollKeepAliveMinutes` or lower `pageSize` when the nodes after it are
  slow. `mode: bulk` writes or deletes a document per row. Set `idField`:
  without it a node started again writes its documents a second time; with it
  `index`, `update` and `delete` do the same again, and `create` needs
  `onConflict: skip` too. `onError: skip` leaves out documents with a fault of
  their own, such as a field of the wrong type, with their rows; any other
  refusal fails the node. The login (`username` and `password`, or `apiKey`,
  for Elasticsearch only) and a private authority (`ca`) come from a `static`
  credential. One with a login must have the key `hosts` too, the `host:port`
  of each server it is for (`*`: any, with a warning in the log), for the same
  reason as `kafka`'s `brokers`. A login over `http://` is refused unless the
  config has `allowPlaintextAuth: true` and the credential has the key
  `allowPlaintext` with the content `true`. A redirect fails the node.
- `sqs` and `pubsub` read a queue until it is empty and then end; to read one
  all the time, start the Pipeline with a Schedule. Both are transforms only:
  the reading mode (`receive`, `pull`) does not use its input but needs an
  incoming edge. Messages are deleted (acknowledged) at the end, after every
  row was written, so **a message can come twice**, and one that was deleted
  just before the pod is lost is gone for that Run. The sending mode (`send`,
  `publish`) writes no output and sends every row again when the node is
  started again. `sqs` takes the node's `aws` credential and talks only to
  the region's own SQS endpoint, without a proxy; `pubsub` takes the node's
  `gcp` credential and talks only to `pubsub.googleapis.com` or a region's
  endpoint.
- `clickhouse` speaks to a ClickHouse server's HTTP port (8443, or 8123
  without TLS) and is a transform only: `mode: query` does not use its input
  but needs an incoming edge, and starts once that input has ended. An error
  that comes in the middle of a result fails the node. `mode: write` inserts
  the rows in batches of up to 100000 and writes no output. A node started
  again sends the same batches with the same `insert_deduplication_token`
  (made of [`RUNNEL_WORK_ID`](#side-effects-and-runnel_work_id)): replicated
  tables drop them, but **a plain `MergeTree` table takes them a second time**
  unless its setting `non_replicated_deduplication_window` is above the number
  of batches. The login (key `password`, and `username`) and a private
  authority (`ca`) come from a `static` credential, which must have the key
  `hosts` too, the servers it is for (`*`: any, with a warning in the log), for
  the same reason as `kafka`'s `brokers`. `tls: disable` needs the key
  `allowPlaintext`, and `tls: require` the key `allowUnverifiedTLS`, with the
  text `true`.
- `dedupe` compares the rows of one Run only, and must not be parallel: each
  batch would start with no keys. It holds about 50 bytes a distinct key, so
  10 million take about 500 MB: give the node that memory. More keys than its
  `maxKeys` fail the node.
- `python` installs the packages its config names when it starts, so its
  pods need network access to the package index (it is marked `network`).
- `python` 0.1.2 and later declares optional `gcp` and `aws` needs: in a
  project with a default Credential of either kind, every such node gets it
  minted. Its docs show `google-cloud-storage` and `boto3`. Its `aws` need
  covers every bucket, so the console warns of each such node until the
  node's own `needs` name the buckets. `js` 0.2.0 and later declares the
  same two needs, without `s3:DeleteObject`, for its `storage` global (see
  [Storage from code](#storage-from-code)).
- `shell` stops at the first failure by default (`set -euo pipefail`), so a
  `grep` that matches nothing fails the node. It installs nothing: a script
  that needs another tool needs an image of your own. It declares the same
  optional `gcp` and `aws` needs as `python`, with the same warning, and its
  image has neither the `aws` nor the `gcloud` command line. Its config
  `env` is not for secrets.
- `pytorch` has an image of several gigabytes, for linux/amd64 only. Upgrade
  Runnel before you install it, ask for a GPU with `nodeClass` or
  `resources.limits["nvidia.com/gpu"]`, and expect a slow first pull, which
  is no failure (`--pull-deadline` in
  [operations](operations.md#running-on-preemptible-nodes)). Its docs, and
  [PyTorch](#pytorch) below, show how a training resumes.
- `decompress` does not bound its output: a small compressed input can
  write a very large stream.
- `parquet-json` reads what `s3-read` and `gcs-read` write for a prefix of
  Parquet files. It first writes its whole input to a temporary file: request
  `ephemeral-storage` for all files together. A small file can hold very many
  rows, so its output is not bounded either.
- `json-parquet` makes one file of its whole input, and must not be parallel:
  each batch would be a file of its own. It has no nested types: a `json`
  column holds any value.
- `zip-list` and `zip-read` need a server that answers range requests;
  `docs/guide/large-data.md`, "One file out of a big remote archive",
  shows them with a Queue.
- The gcs rills and `bigquery` use the Google client's default credentials; the s3 rills use
  the AWS SDK's (see [S3](#s3)); `http`, `sql`, `slack`, `sftp`, `dbt`, `kafka`, `email`, `mongodb`, `redis`, `elasticsearch` and `clickhouse` read a static credential's files under
  `/runnel/credentials/<name>/`.

### S3

`s3-read`, `s3-list` and `s3-write` use the node's `aws` credential. This
Pipeline joins the objects under a prefix into one object:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: merge-exports}
spec:
  nodes:
    - id: read
      rill: s3-read@0.1.1
      config: {bucket: my-data, prefix: exports/2026-12-22/, region: eu-west-1}
      credentials: {aws: my-data-reader}
    - id: write
      rill: s3-write@0.1.1
      config: {bucket: my-data, key: merged/2026-12-22.ndjson, region: eu-west-1}
      credentials: {aws: my-data-writer}
  edges:
    - {from: read, to: write}
```

A node without `credentials` takes the project's default `aws` Credential
([Credentials](credentials.md)). To get a JSON row per object instead of
the content, put `s3-list` (`config: {bucket: my-data, prefix: exports/,
region: eu-west-1}`) in place of `s3-read`.

- **Region.** Pods get no AWS region by themselves: set `region` in the
  config to the bucket's region, or `AWS_REGION` in the node's `env`.
  Without either the node fails with `config: region is required (or set
  AWS_REGION)`.
- **Amazon S3 only.** S3-compatible stores (MinIO, R2, Spaces and the like)
  are not supported: there is no endpoint field, and the session tokens
  Runnel mints come from AWS STS.
- **Customer KMS keys.** Objects encrypted with a customer KMS key need
  more than the rills' own `needs`: `kms:Decrypt` to read them, and
  `kms:GenerateDataKey` and `kms:Decrypt` to write them. The Credential's
  role must allow them, and so must the node's `needs`. A node's own entry
  replaces the rill's, so it lists the rill's actions too:

  ```yaml
  needs:
    - kind: aws
      permissions:
        actions: [s3:PutObject, s3:AbortMultipartUpload, kms:GenerateDataKey, kms:Decrypt]
        resources: ["*"]
  ```

- **Unfinished uploads.** `s3-write` makes its object only when the whole
  input has been uploaded, and aborts the upload when it fails or is
  stopped. If the answer to its last request is lost, the node fails
  although the object may have been written, whole; a re-run writes the
  same key again. A node that is killed cannot abort, and S3 bills the parts it
  keeps: give the bucket a lifecycle rule with
  `AbortIncompleteMultipartUpload`.

### Storage from code

The code of a `js` node (0.2.0 and later) reads, writes and lists objects
through the global `storage`, with `gs://bucket/key` and `s3://bucket/key`
URLs. This Pipeline counts the items of two documents and writes a summary
of each:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: summarise-docs}
spec:
  nodes:
    - id: keys
      rill: inline@0.1.1
      config: {value: "in/a.json\nin/b.json"}
    - id: summarise
      rill: js@0.2.1
      config:
        timeoutMs: 30000
        code: |
          function transform(key) {
            var doc = JSON.parse(storage.read("gs://my-data/" + key));
            var row = {key: key, items: doc.items.length};
            storage.write("gs://my-data/summary/" + key, JSON.stringify(row), {contentType: "application/json"});
            return row;
          }
      credentials: {gcp: my-data-writer}
    - id: drop
      rill: devnull@0.1.0
  edges:
    - {from: keys, to: summarise}
    - {from: summarise, to: drop}
```

- **Time.** Every storage call counts toward `timeoutMs`, 1 second by
  default, and in `process(lines)` all lines of a batch (up to 1000) share
  one: raise it. A timeout fails the node, naming the storage call it cut
  off, and the code cannot catch it; a write cut off may still have landed.
  When a storage call times out at the default, look for lines starting
  `credential gcp:` or `credential aws:` in the node's log.
- **No promises.** Calls are synchronous. The function must not be `async`
  or return a promise, also not one inside a row, and must not leave a
  rejected one unhandled: the node fails (0.1.1 wrote `{}` for a promise).
  The code's own `JSON.stringify` of a promise throws too, where it used to
  give `{}`.
- **Credentials.** Without a Credential of a cloud's kind `storage` throws
  for that cloud. The cluster's own identity is not used, unless the node's
  environment itself names one: a metadata host or web-identity variables,
  for example, set on the node or injected into its pod. The node acts with
  whatever its Credential allows, a project default that it did not name
  included.
- **Replay.** A replayed node writes the same objects again: derive keys
  from the row, not from the time or random values. A node whose output
  depends on a `read` or `list` of data that can change during the Run must
  set `recovery: atomic`, or a replay that sees different data fails the
  node.
- **S3** needs a region, by the same rule as [the S3 rills](#s3): `region`
  in the config, or `AWS_REGION` in the node's `env`.
- **The console's warning.** For `js`, `python` and `shell` nodes, as for the S3
  rills, the console warns `its aws permissions name the resource "*"`:
  narrow it with the node's own `needs`.
- For Python, the docs of the `python` rill show the same with
  `google-cloud-storage` and `boto3`.

### PyTorch

`pytorch` runs a PyTorch program, to train a model or to use one, on a GPU
or a CPU. With `checkpoint` it keeps a folder of the program in GCS or S3,
so that a training goes on where it was after its machine is lost. This
Pipeline saves every 100 steps, resumes from the newest checkpoint, and
saves once more when it is told to stop. On a CPU node leave out
`nodeClass` and the `nvidia.com/gpu` limit:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: train}
spec:
  params:
    type: object
    required: [job]
    properties:
      job: {type: string, minLength: 1}
  nodes:
    - id: start
      rill: inline@0.1.1
      config: {value: go}
    - id: train
      rill: pytorch@0.1.0
      nodeClass: gpu-l4-spot
      resources:
        requests: {cpu: "4", memory: 16Gi, ephemeral-storage: 20Gi}
        limits: {memory: 16Gi, nvidia.com/gpu: 1}
      credentials: {gcp: my-data-writer}
      config:
        checkpoint: {url: "gs://my-data/ckpt/{{$.job}}/", syncSeconds: 60}
        code: |
          import glob, json, os, signal, sys
          import torch

          # A small example. In earnest, save less often than every second
          # sync: here, not more often than about every two minutes.
          STEPS, EVERY, KEEP = 1000, 100, 3
          stop = False

          def on_term(*_):
              global stop
              stop = True

          signal.signal(signal.SIGTERM, on_term)

          ckpt = os.environ["RUNNEL_CHECKPOINT_DIR"]
          device = "cuda" if torch.cuda.is_available() else "cpu"
          model = torch.nn.Linear(10, 1).to(device)
          opt = torch.optim.Adam(model.parameters(), lr=0.01)

          step = 0
          saved = sorted(glob.glob(f"{ckpt}/step-*.pt"))  # by step, not by time
          if saved:
              state = torch.load(saved[-1], map_location=device, weights_only=True)
              model.load_state_dict(state["model"])
              opt.load_state_dict(state["opt"])
              step = state["step"]
          print(f"starting at step {step} on {device}", file=sys.stderr)

          def save():
              path = f"{ckpt}/step-{step:08d}.pt"
              state = {"model": model.state_dict(), "opt": opt.state_dict(), "step": step}
              torch.save(state, path + ".tmp")
              os.replace(path + ".tmp", path)
              for old in sorted(glob.glob(f"{ckpt}/step-*.pt"))[:-KEEP]:
                  os.remove(old)

          while step < STEPS and not stop:
              x = torch.randn(64, 10, device=device)
              loss = (model(x) - x.sum(1, keepdim=True)).pow(2).mean()
              opt.zero_grad()
              loss.backward()
              opt.step()
              step += 1
              if step % EVERY == 0:
                  print(f"step {step}: loss {loss.item():.4f}", file=sys.stderr)
                  save()

          if stop:
              # Only for a small checkpoint: it has seconds to reach the
              # bucket, and does so only if the program exits 0.
              save()
              print(f"stopped at step {step}", file=sys.stderr)
              sys.exit(0)
          print(json.dumps({"step": step}))
  edges:
    - {from: start, to: train}
```

For a checkpoint in S3, use an `s3://` URL, an `aws` Credential, `region`,
and `needs` that name the bucket and the folder. Without them the session
covers every bucket (the rill's default is `*`), and the console warns:

```yaml
needs:
  - kind: aws
    optional: true
    permissions:
      actions: [s3:GetObject, s3:PutObject, s3:ListBucket, s3:DeleteObject, s3:AbortMultipartUpload]
      resources: ["arn:aws:s3:::my-data", "arn:aws:s3:::my-data/ckpt/*"]
```

A `package` in another place needs its own ARNs in the list. Plain keys
(`aws-keys`) cannot be narrowed.

The rill's own docs have the whole reference. The parts to know first:

- **The image.** It ships PyTorch 2.14.1 for CUDA 12.6, so a GPU node's driver
  must support CUDA 12.6. It is about 4 GB compressed, for linux/amd64 only,
  and its first pull on a machine takes minutes. A pull that is only slow
  fails nothing, but once a pull has failed, a retry that is not done
  within the operator's `--pull-deadline` (5 minutes by default, counted
  from the first failed pull) fails the Run. If a single retry can take
  longer, raise it with `runnel install --pull-deadline 30m`, on every
  install
  ([Running on preemptible nodes](operations.md#running-on-preemptible-nodes)).
  On GKE, a copy in Artifact Registry with image streaming avoids the wait
  ([Pulling node images from a mirror](operations.md#pulling-node-images-from-a-mirror)).
- **Upgrade Runnel first.** The rill needs shared memory, which an older
  console drops when it installs it (see [`sharedMemory`](#shared-memory)).
  What is in `/dev/shm` counts against the node's memory limit: set one.
- **Writing a checkpoint.** Write to a name that ends in `.tmp` in
  `RUNNEL_CHECKPOINT_DIR` and rename it: one file per checkpoint, under a new
  name each time. Then no order of saves, syncs and kills loses a checkpoint
  that has reached the bucket. Names that start with `.` or end in `.tmp` are
  never copied. Without the rename a torn file can be copied, over a whole
  one of the same name: when its writer pauses for 8 seconds, when it gives
  up (a full disk, a killed worker under a launcher that lives on), or when
  the file is half written as the program exits 0.
- **When it reaches the bucket.** A file is copied once it is unchanged from
  one sync to the next: up to two intervals after the save, about two
  minutes with the default.
- **How the program ends matters.** After exit 0, also on a stop, the last
  sync copies everything. After a failure or a kill nothing is copied and
  nothing is deleted: what was written in about the last two intervals is
  not in the bucket, and the log names the files left behind. A lost machine
  loses as much.
- **Save less often than every second sync**, with the default not more often
  than about every two minutes. A checkpoint removed before it was at rest is
  never copied, and a program that saves before every sync always has a file
  that waits, so no old checkpoint is deleted until it exits 0 and the bucket
  grows.
- **Keep a checkpoint until it is uploaded.** A checkpoint must stay in the
  folder until it has been uploaded: keep at least two, and save less often
  than one upload takes. Otherwise each file is removed before its upload
  ends and nothing new reaches the bucket.
- **Restore and deletes.** The folder starts empty and is filled from the
  bucket before the program starts; if that fails, so does the node.
  Restored files keep their objects' modification times. An object is
  deleted once its file has been gone for two syncs and at least 8 seconds,
  no file is waiting to be copied, and the bucket has a file at least as new
  and at least half as large. The log says when deletes are held and when
  nothing new reaches the bucket. An old checkpoint may stay at the end.
- **Only checkpoints in the folder.** A file appended to all the time, a log
  or TensorBoard events, is copied only when the program exits 0 and holds
  every delete until then. A large log or dataset at rest can let an older
  checkpoint go.
- **Several files per checkpoint** (a folder each, as Hugging Face's Trainer
  writes) are copied and deleted one by one. Save the new one completely,
  then remove the old one: the other way round can leave parts of both in
  the bucket and no whole checkpoint. Even when you save the new one before
  removing the old, the newest one in the bucket can be incomplete after a
  kill: check that all its files are there, and fall back to the one before.
- **Resume by the step in the name**, as the example does, not by file time:
  a file whose upload was tried again can be newer than those written after
  it.
- **The URL decides which Runs share checkpoints.** For a fresh start per
  job put a run parameter in it, as above. A URL that an empty parameter
  leaves without a folder is refused, but `run-{{$.job}}/` becomes `run-/`:
  make the parameter required, with `minLength: 1`. Two Runs at once on one
  prefix are not supported, and the pod of a lost machine can for a short
  time write over an object of the same name. On S3 a delete goes by name,
  whoever wrote the object last; on GCS only the version the node knows is
  deleted.
- **Not with `parallel`.** The replicas would share one prefix, and a
  replica that handles batches gets 1 second after its stop signal.
- **Stopping.** With a `checkpoint` the program gets SIGTERM and has 8 seconds
  before it is killed; the last sync then has 7 seconds, or what is left of
  about 15 in all. Without a `checkpoint` the program has 18 seconds. A
  second signal loses the last sync. A save on SIGTERM must be small and be
  followed by exit 0 (the node is reported as stopped all the same); for
  checkpoints of gigabytes rely on the periodic syncs. A spot machine gives
  about 30 seconds in all, if any.
- **`package`** is a zip, a tar.gz or a prefix, of at most 100,000 entries
  and 10 GiB. Paths that leave the folder, links and device files are
  refused.
- **`packages`** are PyPI names; `torch` stays at the image's version, and
  `torchvision` and `torchaudio` do if the base image ships them. If not,
  install versions that match the image's PyTorch and CUDA.
  `PIP_INDEX_URL`, `PIP_EXTRA_INDEX_URL` and `PIP_CONFIG_FILE` in the node's
  `env` are honoured. pip runs without the node's cloud credentials; the
  program has them. A package given as a URL or with credentials is refused
  and not repeated in the error.
- **Credentials.** `package` and `checkpoint` use only the Credential the
  node was given, never the machine's identity, unless the node's
  environment itself names one. The Python code is not
  restricted, and whoever writes it can read the node's credentials, as can
  the packages it installs: the same trust as with `python`.
- **S3.** `region` in the config also sets `AWS_REGION` and
  `AWS_DEFAULT_REGION` for the program, unless the node sets one of them.
  Give the bucket a lifecycle rule with `AbortIncompleteMultipartUpload`: a
  node that is killed can leave parts of an upload, which S3 bills.
