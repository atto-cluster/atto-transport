# Testing

This repo is qualified by a Rust contract model plus an Atto fixture, per
the mandatory language policy in README.md: Rust and Atto are the only
implementation and testing languages, negative cases are required, skipped
cases never count as passing, and runs record exact revisions and outcomes.

## How to run

```bash
cargo test --all-targets
```

The CI contract workflow (`.github/workflows/contract.yml`) runs the same
command on every push and pull request.

## Rust contract model — `tests/model.rs`

A std-only model of the transport contract: per-domain ordering, observed
cancellation, reported disconnects and credit conservation. Each rule
carries a positive and a negative case:

- `ordering_holds_within_a_domain` — the domain is the unit of ordering.
- `cancellation_is_observed` — a cancelled send stops before the next
  chunk.
- `a_disconnect_is_reported` — silence is never success.
- `credits_are_conserved_across_disconnects` — no leak, no duplication.

Seeded tests use a deterministic LCG so a failure is replayable from the
same seed.

## Atto fixture — `atto/transport.atto`

The same rules expressed in Atto. Marked NOT_EXECUTED: the Atto backend
for this repo is not yet verified, so the fixture is a written contract,
not a passing test, until a backend runs it. Outcomes will be recorded
here with the exact revision.

## Qualification areas

README.md names: latency, ordering domains, cancellation, disconnects and
credit conservation. Covered today by the ordering, cancellation and
credit cases; latency-budget qualification is tracked as an issue.