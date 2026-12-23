---
id: "0010"
title: Report worker failures through tracing
status: active
created: 2026-12-22
area:
  - api
  - backends
issue: "#7"
tags:
  - tracing
  - dependencies
---

# ADR 0010: Report worker failures through tracing

![Active][status]

## Context

A worker saves the result of each run with a write to the store. When that write fails, no caller waits for an
answer, so the worker has nobody to return the error to. The job then stays running until its timeout and runs again,
and the app never learns why.

## Decision

Jerb reports a failure that no caller can receive as a [tracing] event. The app picks what to do with the events by
the subscriber it installs. Jerb installs none.

## Alternatives

**A callback on the router.** The app would hand jerb a function to call with each error. It adds a public type and a
method for each kind of failure, and an app that sets no callback still loses the error.

**The log crate.** SeaORM and sqlx already report through tracing, so an app with a SQL backend would need both.

## Consequences

- An app that installs no subscriber sees nothing.
- Tracing lands in every build of jerb. A build with a SQL backend already has it through SeaORM.
- The text and fields of an event are for people to read. They may change in any release.

[status]: https://img.shields.io/badge/Active-green?style=for-the-badge
[tracing]: https://crates.io/crates/tracing
