# Rills

A rill is a ready-made node: an image whose label `stream.runnel.descriptor`
carries its descriptor (name, version, category, title, description, docs,
ports, config schema). A Pipeline names an installed rill as
`rill: <name>@<version>`.

The starter rills. The basics `runnel install` installs:

| Rill | Category | |
|---|---|---|
| `router` | transform | sends each row to the first route whose JavaScript filter is true |
| `devnull` | sink | reads its input and discards it |
| `random` | source | random bytes or lines, a count or until stopped |
| `inline` | source | writes a value from its config |
| `mock` | source | given or generated rows; fails on purpose |

Transforms and connectors:

| Rill | Category | |
|---|---|---|
| `js` | transform | a JavaScript `transform(row)` or `process(lines)`, with `storage.read`, `write` and `list` for GCS and S3 |
| `python` | transform | a Python script on stdin/stdout, pip packages from the config |
| `shell` | transform | a bash or sh script on stdin/stdout, with curl, jq, awk, git and more |
| `pytorch` | transform | a PyTorch program on a GPU or CPU, its checkpoints mirrored to GCS or S3 |
| `filter` | transform | the rows for which a JavaScript expression is true |
| `dedupe` | transform | each row only the first time its key is seen, within one Run |
| `json-map` | transform | output fields picked from the row by dot paths |
| `json-split` | transform | one row for each element of an array in each JSON value |
| `csv-json` | transform | CSV records to JSON rows |
| `json-csv` | transform | JSON rows to CSV with a header |
| `parquet-json` | transform | the rows of Parquet files, also several joined, to JSON objects |
| `json-parquet` | transform | JSON rows to one Parquet file with the columns the config names |
| `decompress` | transform | gzip, zlib or a zip's first file, detected |
| `http` | transform | an HTTP request per row (or one, `mode: source`), or all pages of a list; static credential for auth |
| `sql` | transform | PostgreSQL, MySQL or SQL Server: a query's rows (`mode: query`), a lookup per row, or rows written to a table; static credential for the password |
| `slack` | transform | a Slack message per row, or one at the end (`mode: summary`); rows pass through; static credential for the bot token or webhook URL |
| `sftp` | transform | files of an SFTP server: a row per file (`mode: list`), their content (`read`), or the input to one file (`write`); static credential for the password or private key; the host key is checked |
| `bigquery` | transform | BigQuery: a query's rows (`mode: query`), with an optional limit on the bytes it bills, or the input rows loaded into a table by one job (`load`) |
| `dbt` | transform | a dbt project from git, GCS or S3, run on PostgreSQL or BigQuery: one row per model, test or seed; static credential for the password and the git token |
| `kafka` | transform | Kafka: a topic's messages as rows, up to the end it had at the start (`mode: consume`), or a message per row (`produce`); static credential for the login and certificates |
| `email` | transform | an email over SMTP per row (`mode: each`), or one at the end (`summary`), with the rows as an attachment if wanted; rows pass through; static credential for the login |
| `mongodb` | transform | MongoDB: the documents of a query (`mode: find`) or aggregation (`aggregate`) as rows, or rows inserted, upserted or deleted in a collection (`insert`, `upsert`, `delete`); static credential for the login and certificates |
| `redis` | transform | Redis or Valkey: keys by a pattern (`mode: scan`) or a list's items (`pop`) as rows, a key's value added to each row (`get`), or each row written, deleted, published or pushed (`set`, `delete`, `publish`, `push`); static credential for the login and certificates |
| `elasticsearch` | transform | Elasticsearch and OpenSearch: a row per document a search finds (`mode: search`), or a document indexed, updated or deleted per row (`bulk`), whose rows pass through; static credential for the login or API key |
| `sqs` | transform | Amazon SQS: the messages of a queue until it is empty (`mode: receive`), or each input row sent as a message (`send`); `aws` credential |
| `pubsub` | transform | Google Cloud Pub/Sub: the messages of a subscription until it has no more (`mode: pull`), or each input row published to a topic (`publish`); `gcp` credential |
| `clickhouse` | transform | ClickHouse over HTTP: the rows of a query (`mode: query`), or the input rows inserted into a table in batches (`write`); static credential for the login |
| `gcs-read` | source | Google Cloud Storage objects' content |
| `gcs-list` | source | one JSON row per object under a prefix |
| `gcs-write` | sink | the input to one object |
| `s3-read` | source | Amazon S3 objects' content |
| `s3-list` | source | one JSON row per S3 object under a prefix |
| `s3-write` | sink | the input to one S3 object |
| `queue-push` | sink | each row as a Queue item (the `runnel queue push` client) |
| `duckdb` | source | a DuckDB SQL query over local, S3 or GCS files, as NDJSON or CSV |
| `zip-list` | source | one JSON row per file of a remote zip, its index read by HTTP range requests |
| `zip-read` | source | files' content out of a remote zip, by HTTP range requests, decompressed and checked |
| `face-landmarks` | transform | a video to one JSON row per frame: face boxes, blendshapes, head pose (MediaPipe, CPU) |
| `pose-landmarks` | transform | a video to one JSON row per frame: 33 body landmarks a person, in the frame and in metres (MediaPipe, CPU) |

Credentials: the gcs rills and `bigquery` use the Google client's default credentials
(the shim's metadata stand-in, `GCE_METADATA_HOST`); the s3 rills use the
AWS SDK's default chain (the shim's
`AWS_CONTAINER_CREDENTIALS_FULL_URI`); `http` reads a static
credential's files under `/runnel/credentials/<name>/<key>` (the key the
config names, `hosts`, the only servers it may be sent to, and optionally
`ca` and `allowPlaintext`), and so do
`sql` (key `password` with `hosts`, the only servers it may be sent to, or
`dsn`, and optionally `ca`, `allowPlaintext` and `allowUnverifiedTLS`), `slack` (key
`token` or `webhookUrl`) and `sftp` (key `password`, or `privateKey` with
an optional `passphrase`, `hosts`, required with either, `knownHosts`,
needed with a password, and optionally `allowInsecureHostKey`), and `dbt` (key
`password` with `hosts`, and optionally `ca`, `allowPlaintext` and
`allowUnverifiedTLS`, for PostgreSQL; `gitToken` with `gitHosts` for a private
repository), which takes the `gcp` credential for BigQuery and `gs://`, and
the `aws` one for `s3://`, and `kafka` (keys `username` and `password`,
`brokers`, required with them, the only ones they may be sent to, and `ca`, `clientCert` and
`clientKey` for TLS, and `allowPlaintext`), `email` (keys `username` and `password`, `hosts`,
the only servers they may be sent to, needed with them, `ca` and `allowPlaintext`), `mongodb`
and `redis` (keys `username` and `password`, `ca`, `clientCert` and
`clientKey`, `hosts`, required with a password or a client key, and
`allowPlaintext`) and `elasticsearch` (keys `username` and `password`, or
`apiKey`, `hosts`, required with them, `ca` and `allowPlaintext`) and
`clickhouse` (keys `password`, `hosts`, required with it, and optionally
`username`, `ca`, `allowPlaintext` and `allowUnverifiedTLS`), all
optional; `duckdb`
makes DuckDB secrets from the shim's AWS endpoint
(`AWS_CONTAINER_CREDENTIALS_FULL_URI`) and gcp token file
(`/runnel/tokens/gcp`), replaced between statements before each
credential expires (one statement must finish within a credential's
lifetime); `python` declares both cloud needs, optional, and leaves them
to the libraries its script installs (`google-cloud-storage`, `boto3`);
`shell` declares both the same way, and its script reads the token files;
`js` declares both too, optional. Its `storage` global uses only the
credentials the node was given: without one for a cloud, calls to that
cloud throw, and the cluster's own identity is not used unless the node's
environment itself names one (a metadata host or web-identity variables,
for example, set on the node or injected into the pod). `pytorch` declares
both, optional: its own storage (`package`, `checkpoint`) uses only the
node's credentials, by the same rule, and its program gets them as a
`python` script does.

## Layout

- `<name>/main.go`: the program (`python/runner.py` for python,
  `face-landmarks/face_landmarks.py` for face-landmarks,
  `pose-landmarks/pose_landmarks.py` for pose-landmarks). It reads its config from
  `/runnel/config.json`, rows on stdin, writes rows on stdout, and logs and
  claims stdout for ports (`{"runnel":"route","port":…,"lines":N}`) on
  stderr.
- `<name>/descriptor.json`: the descriptor; its `docs` is the Markdown the
  console shows.
- `label/`: `go run ./rills/label rills/<name>` checks a descriptor
  (`pipeline.ParseDescriptor`, name is the directory, version is semver,
  title, description and docs present) and prints it compact, the label's
  value; `-version` prints only the version.
- `internal/rill`: config reading, line reading with flushes while the
  input pauses, and route claims shared by the rills; `internal/jsvm`: the
  JavaScript VM with a time budget per call (router, filter, js), and a context
  for the Go functions the code calls, which ends after the code was
  interrupted, so that its `catch` cannot swallow a timeout or a stop;
  `internal/rowtemplate`: `{{dot.path}}` placeholders filled from a row, in
  texts, URLs and JSON (http, slack, email, redis);
  `internal/gcsfake`, `internal/bqfake` (BigQuery's REST API) and
  `internal/rilltest`: test helpers;
  `internal/s3x`: the S3 rills' client and error messages, with
  `internal/s3fake` its in-process S3 for tests;
  `internal/gcsx`: the GCS client of the gcs rills, `js`, `pytorch` and
  `dbt`, with retries, limits on waiting for a token (and, for the gcs
  rills, for an answer) and error messages that are safe to log;
  `internal/fetch`: a program or project out of a bucket, an archive or a
  prefix, within limits (pytorch, dbt);
  `internal/bucket`: one interface over GCS and S3 objects, and
  `internal/mirror`: a folder kept alike with a prefix of a bucket (both
  pytorch; the rules of copying and deleting are in its package comment);
  `internal/zipremote`: a remote zip read by HTTP range requests (the zip
  rills), with `internal/zipfake` its test server.
- `Dockerfile`: one Go build stage (bigquery, kafka, mongodb and redis, modules
  of their own, have others), one target per rill (distroless
  static, non-root); python is `python:3.12-slim` with a non-root user;
  duckdb (cgo) has its own build stage, cross-compiled like the others,
  and runs on distroless `cc-debian12` with httpfs put in at build time
  (a build-machine binary downloads it for the image's platform:
  `duckdb fetch-extensions <dir> <platform>`).
- `face-landmarks/` is Python (`face_landmarks.py`, MediaPipe Face
  Landmarker and OpenCV headless): its image is `python:3.12-slim` with
  the packages of `requirements.txt` (all pinned by version and wheel
  hash, installed `--no-deps --require-hashes --only-binary=:all:`),
  the libglvnd EGL and GLES libraries MediaPipe links, and the model put
  in at build time from a pinned URL checked by SHA-256. Its Go test runs
  the Python tests with the interpreter in `FACE_LANDMARKS_PYTHON` (a venv
  with `pip install --no-deps --require-hashes --only-binary=:all: -r
  requirements.txt`; its hashes cover Linux amd64 and arm64 and macOS
  arm64) and the model in
  `FACE_LANDMARKS_MODEL`, and skips without them.
- `pose-landmarks/` is its twin for the body (`pose_landmarks.py`, MediaPipe
  Pose Landmarker, the "full" model): the same packages, image and tests,
  with `POSE_LANDMARKS_PYTHON` (the same venv serves both) and
  `POSE_LANDMARKS_MODEL`. Its stderr goes through a filter that leaves out
  what MediaPipe logs on every start, matched line by line.
- `pytorch/` is a Go runner in front of Python: its image is the official
  `pytorch/pytorch` runtime (the tag in the `Dockerfile`, linux/amd64
  only, about 4 GB compressed) with a non-root user and
  `/usr/local/lib/runnel/constraints.txt`, which `constraints.py` writes at
  build time to hold pip at the image's `torch` (and its `torchvision` and
  `torchaudio`, if it has them).
- `shell/` is a Go runner in front of `bash` or `sh`: its image is
  `debian:trixie-slim` with a non-root user and the tools its docs name.
- `dbt/` is a Go runner in front of `dbt`: its image is `python:3.12-slim`
  with a non-root user, git, and dbt-core, dbt-postgres and dbt-bigquery with
  the versions of `constraints.txt`. To raise them, install the three new
  versions into a new Python 3.12 venv, write its `pip freeze` there, and
  change the `Dockerfile` and the docs (a test compares them). The runner is
  `/usr/local/bin/dbt-runner`, as `dbt` is dbt's own name there. It has a test
  with a real dbt and PostgreSQL behind the build tag `dbtrill_integration`:
  `go test -tags dbtrill_integration -run TestReal -count=1 -v ./rills/dbt`,
  with `dbt` in `PATH` and `RUNNEL_DBT_TEST_POSTGRES_HOST`, `_PORT`, `_DB`,
  `_USER` and `_PASSWORD_FILE` (a path) naming a database it may make and drop
  a schema in; with `RUNNEL_DBT_TEST_POSTGRES_CA`, the path of the server's PEM
  authority, it connects with `verify-full`, else without TLS. It skips
  without them.
- `duckdb/` is its own Go module (`runnel.stream/runnel/rills/duckdb`,
  the root module replaced by `../..`), so the DuckDB driver and its cgo
  library stay out of the root `go.mod`: test it from its directory
  (`cd rills/duckdb && go test ./...`; `make test` does).
- `sql/` has tests against real databases behind the build tag
  `sqlrill_integration`: `go test -tags sqlrill_integration ./rills/sql`
  with `RUNNEL_SQL_TEST_POSTGRES_DSN`, `RUNNEL_SQL_TEST_MYSQL_DSN` and
  `RUNNEL_SQL_TEST_SQLSERVER_DSN` set to connection strings (as in the rill's
  docs) of databases it may make and drop tables in; each skips without its
  variable. With `RUNNEL_SQL_TEST_POSTGRES_CA`, `RUNNEL_SQL_TEST_MYSQL_CA` or
  `RUNNEL_SQL_TEST_SQLSERVER_CA`, the path of the PEM authority of that
  server's certificate, they test `tls: verify-full` too.
- `bigquery/` is its own Go module too (`runnel.stream/runnel/rills/bigquery`):
  BigQuery's client brings Apache Arrow and newer `golang.org/x` modules,
  which stay out of the root `go.mod`. Test it from its directory. It has a
  test against real BigQuery behind the build tag `bigquery_integration`:
  `cd rills/bigquery && go test -tags bigquery_integration -run
  TestRealBigQuery -count=1 -v .` with `RUNNEL_BQ_TEST_PROJECT` and
  `RUNNEL_BQ_TEST_DATASET` set to a project and an existing dataset it may
  make and drop a table in (and `RUNNEL_BQ_TEST_LOCATION`, its location,
  outside US and EU and to test loads that are started again),
  with the machine's application default credentials; it skips without them.
- `kafka/` is its own Go module too (`runnel.stream/runnel/rills/kafka`), so
  the Kafka client, franz-go, stays out of the root `go.mod`. Its version is
  the last one for Go 1.25, which the `Dockerfile` builds with. Test it from
  its directory; its tests run against franz-go's in-process cluster (kfake).
  It has a test against a real cluster behind the build tag
  `kafka_integration`: `cd rills/kafka && go test -tags kafka_integration
  -run TestRealKafka -count=1 -v .` with `RUNNEL_KAFKA_TEST_BROKERS` set to
  the `host:port` of brokers without TLS and login. For a login with
  SCRAM-SHA-256 it takes `RUNNEL_KAFKA_TEST_SASL_BROKERS`,
  `RUNNEL_KAFKA_TEST_USER` and `RUNNEL_KAFKA_TEST_PASSWORD_FILE` (a path).
  It makes a topic and groups, and deletes them; it skips without
  either list of brokers.
- `email/` uses the standard library's `net/smtp`; its tests run against an
  SMTP server of their own. It has a test against a mail catcher with
  Mailpit's HTTP API behind the build tag `email_integration`: `go test -tags
  email_integration -run TestRealSMTP -count=1 -v ./rills/email` with
  `RUNNEL_EMAIL_TEST_SMTP` set to the `host:port` of its SMTP server, without
  TLS and login, and `RUNNEL_EMAIL_TEST_API` to its API, such as
  `http://127.0.0.1:8025`; it skips without them.
- `mongodb/` is its own Go module too (`runnel.stream/runnel/rills/mongodb`),
  so MongoDB's driver stays out of the root `go.mod`. Test it from its
  directory; its tests run against an in-process server of their own. It has a
  test against a real server behind the build tag `mongodb_integration`: `cd
  rills/mongodb && MONGODB_TEST_HOSTS=127.0.0.1:27017 go test -tags
  mongodb_integration -run TestRealMongoDB -count=1 -v .` with one or more
  `host:port` without TLS, commas between them. For a login it takes
  `MONGODB_TEST_USERNAME` and `MONGODB_TEST_PASSWORD_FILE` (a path). It makes
  a database and drops it; it skips without `MONGODB_TEST_HOSTS`.
- `redis/` is its own Go module too (`runnel.stream/runnel/rills/redis`), so
  the Redis client, go-redis, stays out of the root `go.mod`. Test it from its
  directory; its tests run against an in-process server (miniredis). It has a
  test against a real Redis or Valkey, 6.2 or later, behind the build tag
  `redis_integration`: `cd rills/redis && REDIS_TEST_HOST=127.0.0.1:6379 go
  test -tags redis_integration -run TestRealRedis -count=1 -v .` with the
  `host:port` of a server without TLS, and `REDIS_TEST_PASSWORD_FILE` (a path)
  if its default user has a password. It makes keys in database 0 and deletes
  them; it skips without `REDIS_TEST_HOST`.
- `elasticsearch/` uses the standard library only; its tests run against an
  HTTP server of their own. It has a test against a real Elasticsearch or
  OpenSearch behind the build tag `elasticsearch_integration`:
  `ELASTICSEARCH_TEST_URL=http://127.0.0.1:9200 go test -tags
  elasticsearch_integration -run TestRealServer -count=1 -v
  ./rills/elasticsearch`. For a login it takes `ELASTICSEARCH_TEST_USERNAME`
  and `ELASTICSEARCH_TEST_PASSWORD_FILE`, and for a private authority
  `ELASTICSEARCH_TEST_CA_FILE` (both paths). It makes an index and deletes it;
  it skips without `ELASTICSEARCH_TEST_URL`.
- `sqs/` has a test against an SQS emulator (ElasticMQ or LocalStack) behind
  the build tag `sqsrill_integration`:
  `RUNNEL_SQS_TEST_ENDPOINT=http://127.0.0.1:9324 go test -tags
  sqsrill_integration -run TestRealSQS -count=1 -v ./rills/sqs/`. It makes
  queues and deletes them; it skips without the variable.
- `pubsub/` uses Pub/Sub's REST interface with the standard library. It has a
  test against the Pub/Sub emulator behind the build tag
  `pubsubrill_integration`: `RUNNEL_PUBSUB_TEST_EMULATOR=127.0.0.1:8085 go test
  -tags pubsubrill_integration -run TestEmulator -count=1 -v ./rills/pubsub/`.
  It skips without the variable.
- `clickhouse/` uses the standard library only, over ClickHouse's HTTP
  interface; its tests run against an HTTP server of their own. It has a test
  against a real ClickHouse behind the build tag `clickhouserill_integration`:
  `RUNNEL_CLICKHOUSE_TEST_URL=http://127.0.0.1:8123 go test -tags
  clickhouserill_integration -run TestRealServer -count=1 -v ./rills/clickhouse`.
  For a login it takes `RUNNEL_CLICKHOUSE_TEST_USER` and
  `RUNNEL_CLICKHOUSE_TEST_PASSWORD`. It makes tables and drops them; it skips
  without `RUNNEL_CLICKHOUSE_TEST_URL`.

## Build

```sh
make rills        # local images ghcr.io/runnel-stream/<name>:<version>
make rills-push   # multi-platform build and push (buildx, registry login)
make rills RILLS=pytorch        # only by name: gigabytes, linux/amd64
make rills-push RILLS=pytorch
```

To release a new version of a rill, raise `version` in its descriptor: the
image tag is taken from it.

`runnel install` installs the basics at the versions in
`internal/install/rills.json`: after raising a version, run `go generate
./internal/install` (a test of `internal/install` fails while the file is
stale).
