# ADR-0001: Record architecture decisions

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

This project exists to show how distributed transactions are designed, so the reasoning behind each choice matters as much as the code. Decisions such as "orchestration here, choreography there" are invisible in a diff a few months later.

## Decision

Every decision that is expensive to reverse or that a reviewer would question gets an Architecture Decision Record in `docs/adr/`, named `NNNN-short-title.md`, with these sections:

- **Context**: the forces at play and the constraints
- **Decision**: what was chosen
- **Alternatives considered**: what was rejected and why
- **Consequences**: what gets easier and what gets harder

An accepted ADR is never edited to change its decision. A new ADR supersedes it and the old one has its status updated to `Superseded by ADR-NNNN`.

## Consequences

- The trade-offs are reviewable without reading the whole codebase.
- Each significant change carries the small cost of writing an ADR.
