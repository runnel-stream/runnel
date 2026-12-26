# Contributing

Runnel is alpha and changes fast. Before a large change, open an issue and
describe what you want to do.

## Building and testing

You need Go 1.25, Node 22 (for the console) and Docker.

    make build        # the binaries, into bin/
    make test         # the Go tests of the engine and of the rills
    make test-web     # the console's tests

Tests that need a cluster use a local kind cluster of their own
(`make kind-up`, `make test-kind`, `make kind-down`). They refuse any other
cluster.

## Rills

A rill lives in `rills/<name>/` with a `descriptor.json`; `rills/README.md`
and `docs/guide/rills.md` describe what a rill is.

## Pull requests

- Keep a change to one subject, with tests.
- By contributing you agree that your contribution is licensed under the
  Apache License 2.0, as the rest of the project.
