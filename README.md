# ParikshaHub

Exam platform for a (fictional) state recruitment board: application → fee →
centre allocation → admit cards → answer-sheet scanning → scoring → answer-key
revision → results. Built as an event-driven set of services with workers on
RabbitMQ.

> Work in progress. Setup, test and scenario commands will be filled in as the
> platform comes together.

## Repository layout

| Path | What lives there |
|---|---|
| `apps/web` | Plain React + Vite UI (one login per role) |
| `services/registration` | Applicants, login, fees, payments, refunds |
| `services/exam-ops` | Centres, seat allocation, admit cards (+ allocation and admit-card workers) |
| `services/evaluation` | Scan uploads, answer keys, scoring, normalisation, result revisions (+ scan and scoring workers) |
| `simulators/gateway` | Payment gateway simulator with fault switches |
| `simulators/hub` | Scanning hub simulator that uploads generated scan records |
| `packages/shared` | Event envelope, outbox/inbox, RabbitMQ helpers, clock, logging, auth |
| `tools/scenarios` | Scenario runner (`--scenario N --seed S`) |
| `tools/loadtest` | Result-lookup load test |
| `infra/` | Postgres init (per-service databases), RabbitMQ config |
| `docs/` | Solution, OpenAPI, events catalogue, operations, ADRs, design spec |

## Stack

React + Vite · Node.js + Express + TypeScript · PostgreSQL + Drizzle · Redis ·
RabbitMQ · MinIO · Docker Compose

## Documents

- [Design spec](docs/superpowers/specs/2026-12-05-parikshahub-design.md)
- `docs/solution.md`, `docs/openapi.yaml`, `docs/events.md`, `docs/operations.md` — coming
