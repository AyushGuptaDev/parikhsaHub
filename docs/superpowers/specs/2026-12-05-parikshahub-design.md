# ParikshaHub — Design Spec

Date: 2026-12-05 · Deadline: Sun 6 Dec 2026, 11:59 pm IST (last commit before it is reviewed)
Source brief: `take-home_assessment_____software_engineer__full_stack_.pdf` (Algohire)

## 1. Intent

Algohire's take-home: build the core of ParikshaHub, a recruitment-exam platform
(application → fee → allocation → admit card → scanning → scoring → key revision
→ results). They judge **correctness under failure first**, then architecture,
problem understanding, tests, judgement, code quality. UI is irrelevant beyond
"plain and working".

We have ~28 working hours. The goal is to **clear the "Minimum" level completely
and honestly**, then add "Strong" items in a fixed priority order until time
runs out. A minimum submission that runs beats an ambitious one that doesn't.

## 2. Goals, non-goals, anti-goals

**Goals (must ship — the Minimum level)**
- G1. `docker compose up` from a fresh clone starts every service, worker, data
  store, broker, object store, simulator and demo data.
- G2. Three services and four worker kinds that talk only through events and
  work queues on **RabbitMQ**. No service reads another's database.
- G3. Scenarios **1, 2, 4, 7, 10** work, each has an automated test, and each
  runs through the scenario runner with fault injection, repeatable from a seed.
- G4. At least one invariant tested with randomly generated action sequences
  (property test).
- G5. Docs: `README.md`, `docs/solution.md`, `docs/openapi.yaml`,
  `docs/events.md`, `docs/operations.md`.
- G6. Public deployment (one VM, same compose file) + demo login per role.
- G7. ≤3 min video: architecture, one candidate end to end, scenario 4 with a
  worker killed.

**Stretch, in this order** (each only if the previous is done and green)
1. Scenario 11 (scoring worker crash mid-rescore) — mostly falls out of 4/10.
2. Scenario 16 (corrupt sheet → DLQ + alert) — falls out of 7.
3. Scenario 5 (photo change → priority reissue) — falls out of 4.
4. Scenario 12 (results read model, publish minute, survives scoring down).
5. Scenario 9 (objections + refund exactly once) — reuses payment machinery.
6. Scenario 3 (centre cancellation), 13 (SMS/WhatsApp), then the rest.

**Non-goals**
- Real PDF design polish, real OCR, real gateways/vendors.
- Kubernetes, autoscaling, multi-region. Discussed in `operations.md` only.
- A results-day–grade CDN setup; we load-test a scaled-down version and report numbers.

**Anti-goals (failure even if it "works")**
- Claiming a scenario passes when its test doesn't prove it.
- Anything that needs manual steps after `docker compose up`.
- Code the candidate can't explain line by line in the live follow-up.
- Adding dependencies we can't justify ("anything you add, we will ask why").

## 3. Constraints (from the brief)

- Stack: React + Vite; Node.js + Express + TypeScript; PostgreSQL with
  migrations (we pick **Drizzle**); Redis; S3-compatible store (**MinIO**);
  broker of our choice (defended below).
- Scale numbers to design for (and report against): 9 lakh applicants, 450
  centres × 200–1,200 seats, 30 districts, 3 shifts / 2 days, 150 questions per
  shift, 2 lakh sheet images per night, 20 lakh result lookups in hour one.
- Marking: +1 correct, −0.25 wrong, 0 blank; dropped question = +1 for everyone
  in that shift; multi-answer question accepts any listed answer.
- Normalisation: `(raw − shiftMean) / shiftSD × overallSD + overallMean`, 2 dp.
- Merit tie-break: fewer wrong answers, then earlier date of birth.
- Time must be injectable; every request/job/event traceable by one ID.

## 4. Approaches considered (broker & topology)

| Option | Trade-off | Verdict |
|---|---|---|
| **A. RabbitMQ for both events and work queues, transactional outbox in Postgres** | A real broker built for exactly this: durable queues, manual acks (a killed worker's unacked message is redelivered), dead-letter exchanges, native priority queues (`x-max-priority`), per-consumer `prefetch` for back-pressure, publisher confirms. One system for events and jobs. Weakness: no long-term replay, so history must live elsewhere. | **Chosen.** |
| B. Redis Streams + BullMQ | No extra container (Redis is mandated anyway), very convenient job API. But Redis is a cache first; durability needs AOF tuning, and "the broker" becomes the same box as the cache, so a cache outage takes the pipeline down. | Rejected. |
| C. Kafka / Redpanda | Real log, replay forever. Heavy for a laptop demo, slow to set up, overkill for 3 services. | Rejected for the deadline; named as the production path in `operations.md`. |

Durable history lives in Postgres (outbox tables are kept, not deleted), so
"rebuild from history" never depends on the broker. Redis stays for what the
brief mandates it for: cache (result lookups, admit-card status), the test
clock offset, and the scenario lock. Client library: `amqplib` (thin, no
framework), wrapped in `packages/shared`.

Deployment topology: single VM running the same compose file (+ prod override and
Caddy for HTTPS). Chosen over Render/Railway (per-service cost, sleeping
containers break workers) and over managed RDS (second config to debug).

## 5. Architecture

### 5.1 Services and what they own

Each service has its **own Postgres database and DB user** inside one Postgres
container; users have no grants on other databases (enforces the boundary).

| Service | Owns (data) | Public responsibilities | Workers (same image, different command) |
|---|---|---|---|
| `registration` | applicants, applications, fee orders, payments, refunds | apply, pay, gateway callbacks, reconciliation, (stretch) objection fees | `payment-reconcile-worker` (light; driven by a periodic tick) |
| `exam-ops` | centres, centre-shift capacity, allocation runs, seat assignments, admit cards | run allocation, admit-card status/download, QR verification | `allocation-worker`, `admitcard-worker` |
| `evaluation` | scan batches, sheets, answer-key versions, scores, normalisation versions, result revisions | hub uploads, key publication, rescoring, candidate marks + "why changed" | `scan-ingest-worker`, `scoring-worker` |

Supporting processes:
- `outbox-relay` per service (in-process loop is fine; builder's call) — reads
  unpublished outbox rows, publishes them to RabbitMQ with publisher confirms,
  marks them published.
- Simulators: `sim-gateway`, `sim-hub` (Minimum). Later: `sim-sms`,
  `sim-whatsapp`, `sim-dept`.
- `web`: React/Vite build served by nginx; also reverse-proxies `/api/<service>`.
- One-shot: `migrate` (runs all Drizzle migrations), `seed` (demo data).
- Tooling containers (profiles): `tests`, `scenarios`, `loadtest`.

### 5.2 Events (RabbitMQ topic exchange)

- One durable topic exchange `events`. Routing key = `<producer>.<EventType>.v<version>`
  (e.g. `registration.FeeSettled.v1`). Each consuming service declares its own
  durable queue (`exam-ops.events`, `evaluation.events`) bound to the keys it
  needs, so a service that is down simply accumulates messages.
- Messages are persistent; the outbox relay uses **publisher confirms** and marks
  an outbox row published only after the broker confirms it.
- Consumer failures: nack → retry queue with TTL (back-off 1s, 5s, 30s, 2m, 10m via
  per-delay retry queues + DLX back to the main queue); after 5 tries → the
  service's `.dead` queue.
- Envelope (versioned):
  ```json
  { "eventId": "uuid", "type": "FeePaid", "version": 1,
    "occurredAt": "ISO", "producer": "registration",
    "correlationId": "uuid", "causationId": "uuid|null",
    "aggregateId": "applicant-123", "aggregateSeq": 7,
    "payload": { } }
  ```
- **Outbox**: state change + outbox row in the same DB transaction (invariant:
  state and announcement never disagree).
- **Inbox**: consumers record `eventId` in a `processed_events` table in the same
  transaction as their own state change → duplicates are no-ops.
- **Ordering**: consumers use `aggregateSeq` to ignore stale updates (last-writer
  by sequence, not arrival).
- **Versioning**: consumers accept known versions via small upcasters; unknown
  newer versions are parked in a `parked_events` table, not crashed on
  (groundwork for scenario 17).
- Acks are manual and sent only after the consumer's DB transaction commits, so
  a crash before commit means redelivery, and the inbox makes redelivery safe.

Initial event catalogue (Minimum):

| Event | Producer | Consumers | Purpose |
|---|---|---|---|
| `ApplicationSubmitted` v1 | registration | exam-ops | candidate details, district prefs, accessibility, application time |
| `FeeSettled` v1 (paid or waived) | registration | exam-ops | only settled applicants are allocated |
| `SeatAllocated` v1 | exam-ops | evaluation | roll number ↔ centre/shift (so sheets can be validated) |
| `AdmitCardIssued` v1 / `AdmitCardInvalidated` v1 | exam-ops | (notifications, later) | |
| `SheetScored` v1 | evaluation | (results read model, later) | |
| `AnswerKeyPublished` v1 | evaluation | evaluation (rescore saga) | starts the rescore process |
| `NormalisationComputed` v1, `ResultRevisionPrepared` v1 | evaluation | evaluation / later results | |

### 5.3 Work queues (RabbitMQ)

Queues: `allocation`, `admitcard`, `scan-ingest`, `scoring`, `payment-reconcile`,
each durable, declared with `x-max-priority: 10` and a dead-letter exchange.
- **Kill safety**: manual ack after the job's work is committed; a killed worker's
  unacked messages go back to the queue automatically.
- **Idempotency**: every job carries a deterministic `jobKey`
  (e.g. `card:{candidateId}:{cardVersion}`); the worker's DB has a unique
  constraint on the result, so a redelivered or re-enqueued job is a no-op.
  Bulk runs also track jobs in a `job_ledger` table (queued/done) so a sweep can
  find and re-enqueue gaps.
- **Retry + back-off**: on failure, republish to `<queue>.retry.<delay>` (TTL
  queues dead-lettering back to the main queue: 1s, 5s, 30s, 2m, 10m); after 5
  attempts → `<queue>.dead`. Dead messages are logged at `error` with the
  correlationId and listed by `GET /admin/dlq` ("someone is told").
- **Priority**: urgent jobs (reissued cards) published with priority 9, bulk 1.
  Note: RabbitMQ priority only reorders messages *waiting* in the queue, so
  workers use a small `prefetch` (e.g. 5) for priority to take effect quickly.
- **Back-pressure**: `prefetch` caps in-flight work per worker; vendor-facing
  workers (later: SMS) rate-limit in the worker. Messages wait safely in the
  durable queue.
- Scaling: `docker compose up --scale <worker>=N`; concurrency via env vars.

### 5.4 Cross-cutting

- **Clock**: every service reads time via `clock.now()` = real time + offset
  stored in Redis key `clock:offset_ms`. Non-prod admin endpoint
  `POST /admin/clock` sets it. Scenario runner uses it. Scenario runs against
  one stack are **serial**: the runner takes a Redis lock `scenario:lock` and
  resets the offset to 0 when it finishes. Unit tests inject a fake clock
  object directly and never touch Redis.
- **Tracing**: `x-correlation-id` header in, generated if absent; copied into
  every outbox event and job's data; every log line (pino, JSON) includes it.
- **Auth**: simple JWT (shared secret from env), roles: `candidate`, `admin`
  (controller), `finance`, `expert`, `hub`, `department`. Seeded demo logins.
  Candidates can only read their own records (invariant 10) — checked in every
  handler by `applicantId === token.sub`.
- **Money and marks never use floats.** Money in paise (integers). Raw marks in
  quarter-points (integers: correct = 4, wrong = −1). Normalisation uses
  `decimal.js` and stores results as Postgres `numeric(8,2)`, rounding half-up.
- **Shared package** `packages/shared`: envelope types, outbox/inbox helpers,
  clock, logger, queue factory, auth middleware. Kept small.

### 5.5 Repo layout

```
pnpm workspace
apps/web
services/registration   (api + workers, own drizzle schema & migrations)
services/exam-ops
services/evaluation
simulators/gateway  simulators/hub
packages/shared
tools/scenarios  tools/loadtest
docs/ (solution.md, openapi.yaml, events.md, operations.md)
docker-compose.yml  docker-compose.prod.yml
```

## 6. Derived requirements, conflicts and decisions

These become the "requirements derived" and ADR sections of `docs/solution.md`.

**D1 — Gateway callback vs status query disagree.** The status query is the
source of truth. A callback never marks a payment paid by itself; it triggers a
status verification. A reconcile job polls PENDING orders past a timeout.

**D2 — "Pays once".** One fee order per applicant may be in `PENDING|PAID`
(partial unique index). A new attempt is allowed only after the previous is
confirmed `FAILED`. If the gateway still reports two successful captures for one
applicant (e.g., second order created after a false failure), the later one is
refunded automatically through a refund record with a unique key per payment →
net charge is exactly one fee.

**D3 — Allocation order and fairness.** Deterministic, pure function of input:
1. Only fee-settled applicants. Sort key: `(applicationTime, applicantId)`.
2. **Pass 1**: applicants with accessibility needs, in that order, get
   ground-floor seats only, walking their 3 district preferences.
3. **Pass 2**: everyone else, same order, walking preferences.
4. Within a district, candidate slots are filled in fixed order
   `(centreId, shift)`; a centre-shift is never filled past its seat count
   (ground-floor seats tracked separately as a subset).
5. Anyone who fits none of their 3 districts goes to an `unallocated` list with
   a reason (not silently placed elsewhere).
Accessibility goes first because "needs must be met" is a hard rule, while
application-time order is a fairness preference. Output hash
(SHA-256 of sorted assignments) is stored per run to prove identical reruns.
A scribe needs a ground-floor seat; we assume the scribe does not consume a
candidate seat (open question Q2).

**D4 — Shift assignment.** The brief says "three shifts over two days": **3
shifts in total** (e.g. Day 1 AM, Day 1 PM, Day 2 AM), each with its own paper.
Capacity is tight: 450 centres × ~700 avg seats × 3 ≈ 9.4 lakh slots for ~9
lakh applicants, so the unallocated list is a real outcome, not a corner case.
The brief doesn't say how shifts are chosen. Decision: shift is part of the slot
(`centre, shift`), filled in order shift 1→3 per centre. Each candidate sits
exactly one shift. (Q1)

**D4a — Allocation runs and reruns.** Allocation runs once, after the fee
deadline, over fee-settled applicants. A run records an **input hash** (sorted
applicant inputs + centre capacities) and an **output hash**. The first run for
an input is committed: it writes assignments and emits `SeatAllocated`. Any
later run on the same input is a **verification run**: it recomputes, records
its output hash, and must match; it writes no assignments and emits no events.
A run on changed input (e.g. centre cancellation, stretch S3) is a new
committed run that only moves affected candidates. Applicants settling after the
committed run are out of scope for the Minimum (listed as a limitation).

**D4b — Identity across services.** `registration` owns login and issues JWTs
for all roles (seeded staff users live there too). Candidate tokens carry
`sub = applicantId`. `SeatAllocated` carries `applicantId, rollNumber, centreId,
shift`. `evaluation` also consumes `ApplicationSubmitted` but stores only
`applicantId` and `dateOfBirth` (needed for the merit tie-break) — no other
personal data crosses into evaluation. Evaluation answers candidate requests by
mapping `token.sub → rollNumber`.

**D5 — Scan identity.** A sheet's identity is its printed `sheetId` (roll number
+ shift), not the upload. Storage key `sheets/{shift}/{sheetId}` and a unique
row per `sheetId` make duplicate uploads no-ops. Same `sheetId` with a
**different hash** is flagged as a conflict for a human, never silently replaced.

**D6 — Scan input is the OMR scanner's JSON output, not images.**
Reading images is not what the brief judges, and there is no real hub. We
assume the OMR machine at each hub reads the paper and produces one JSON
**scan record** per sheet. That record is what hubs upload.

```json
{
  "sheetId": "S1-R0001234",          // printed on the sheet: shift + roll number
  "rollNumber": "R0001234",
  "shift": 1,
  "readable": true,                   // scanner's own verdict; false → human review
  "responses": [                      // exactly 150 entries, one per question
    { "questionId": "S1-Q001", "optionId": "S1-Q001-B" },
    { "questionId": "S1-Q002", "optionId": null }      // null = not marked (blank)
  ]
}
```

- **Storage and traceability (invariant 5)**: the raw uploaded JSON is stored
  as-is in MinIO at `sheets/{shift}/{sheetId}.json`, with its SHA-256 recorded.
  Every score row references that object key + hash, the key version and the
  normalisation version.
- **Scoring**: for each response, look up the question in the shift's key
  version. Dropped → +1 (4 quarter-points) regardless; `optionId` null → 0;
  `optionId` in the accepted set → +1; otherwise → −0.25.
- **Validation** (sheet goes to `NEEDS_REVIEW` instead of being scored): not
  exactly 150 responses, unknown or duplicate `questionId`, `optionId` not
  belonging to that question, `readable: false`, or `rollNumber` not allocated
  to that shift.
- **Corrupt (S16)**: body is not valid JSON or its hash does not match the
  manifest → dead queue + alert, never blocks the queue.
- **Question papers + keys**: `seed` generates, per shift, 150 questions with
  ids `S{shift}-Q{nnn}` and 4 options each `S{shift}-Q{nnn}-{A..D}`, plus the
  true answers. Provisional key v1 is seeded with a few deliberate mistakes so
  a revision has something to fix. Experts publish keys via
  `POST /evaluation/keys` `{shift, status, answers: {questionId: [optionId...] | "DROPPED"}}`;
  the plain UI posts the same JSON; the runner uses the same API.
- **Candidate answers**: `sim-hub` gets its allocated candidates via a hub API
  (not the DB) and generates responses from `hash(seed, rollNumber)` with a
  per-candidate "ability" so scores spread. Hub switches: `unreadableRate`
  (`readable: false`), `invalidRate` (bad ids), `corruptRate` (broken JSON),
  `breakAfterN`, `uploadTwice`.
- **Stated limitation**: no image capture or optical reading; we trust the
  hub scanner's output and validate it.

**D7 — When scoring must wait for manual review (scenario 8 decision).**
Individual sheet scoring never waits. **Normalisation of a shift waits until
every sheet of that shift is scored** (the shift mean/SD would change otherwise),
and therefore publication waits too (invariant 6).

**D7a — The expected set of sheets for a shift.** Expected = candidates
allocated to that shift (from `SeatAllocated`). A shift becomes **closed** when
an admin calls `POST /evaluation/shifts/{shift}/close` after hubs report done.
At close, allocated candidates with no sheet are marked **absent** (until the
stretch attendance feed, S15, replaces this). Normalisation for a shift runs only
when it is closed **and** no sheet is in `NEEDS_REVIEW`. Minimum includes a bare
review flow so this can complete: `GET /evaluation/review-queue` and
`POST /evaluation/sheets/{sheetId}/review` (admin submits a corrected scan record in the same JSON shape; the
score records `source = manual`, reviewer id).

**D8 — Key revision semantics.** Answer keys are versioned rows per shift:
`(shift, version, status: provisional|final, answers[150] each = set of
accepted options | DROPPED)`. A dropped question gives +1 (4 quarter-points) to
every candidate who **sat that shift**, attempted or not. Publishing a new key
version starts the rescore saga (D9).

**D9 — Rescore saga (scenario 10/11).** `AnswerKeyPublished(shift, v)` →
evaluation creates a `rescore_run` row → enqueues one scoring job per sheet in
that shift with `jobKey = rescore:{sheetId}:{keyVersion}` → each job writes a
`scores` row unique on `(sheetId, keyVersion)` → when the count of scores for
`(shift, v)` equals sheets in the shift, the run completes →
normalisation version N+1 is computed over the **latest key version of every
shift** (provisional or final) → a new result revision is prepared with a reason. If a step fails, its jobs
retry; the run stays `IN_PROGRESS` and is visible on `/admin/runs`; nothing is
published from a partial run.

Lifecycle: provisional keys for all 3 shifts → scoring → normalisation v1 →
**result revision 1 = provisional result** (visible to the candidate, labelled
provisional, so "why did my marks change" has something to compare against).
Revised keys are published as `final`; a shift with no changes gets its
provisional key re-published as `final` unchanged (no rescore needed — same
answers). Only a revision where **every** shift's key is `final` can be marked
publishable (invariant 6). In S10 the runner finalises the other two shifts
unchanged and revises one.

**D10 — "Why did my marks change".** Each score row stores per-question outcome.
The candidate endpoint returns, between two revisions: the questions whose
outcome changed (old → new, with the key versions), the raw delta, the
normalisation versions and the normalised delta.

**D11 — Normalisation details.** Population SD. "Overall" = all present
candidates across all shifts. Rounding half-up to 2 dp. If a shift's SD is 0,
normalised = overall mean (documented edge case). (Q3)

**D12 — Chairman vs IT cell (stretch / scenario 12).** "Live at the exact minute
for everyone" + 20 lakh lookups: results are precomputed into a read model before
the minute; the read path checks `clock.now() >= publishAt` and returns nothing
before it. Read model is separate from scoring, so lookups survive scoring
being down.

Remaining conflicts to name in `solution.md` even if not built: SMS cheap vs
WhatsApp reliable (send SMS first, fall back to WhatsApp for unconfirmed after a
deadline; dedupe per `(candidate, notification, channel)`); departments down
(signed webhook with outbox + retries + pull endpoint for catch-up).

## 7. Minimum scenarios — what "done" means

Each scenario has (a) an automated test in the service's test suite and (b) a
runner script in `tools/scenarios` that drives the live stack over HTTP,
injects faults through simulator control endpoints, then calls every service's
`GET /admin/invariants` (each service checks its own invariants against its own
DB and returns pass/fail with details). Runner usage:
`docker compose run --rm scenarios --scenario 4 --seed 42 [--scale small|full]`.

**S1 — Payment timeout + duplicate/late callback.**
Sim gateway switches: `timeoutOnCreate`, `duplicateCallback`, `callbackDelayMs`,
`statusDisagrees`. Runner: apply → pay → gateway times out → duplicate callback
now, another advanced by clock +1h. Pass: one `PAID` payment, one
`FeeSettled` event, zero net double charge, invariant 1 holds.

**S2 — Allocation for 9 lakh.**
Seed generates applicants deterministically from the seed (`--scale full` =
9,00,000; `small` = 50,000 default for CI). Runner triggers allocation twice.
Pass: no centre-shift over capacity, every accessibility applicant on a
ground-floor seat (or on the unallocated list with a reason), each candidate
exactly one seat, both run hashes identical. Allocation worker loads into memory,
computes, writes with `COPY`/batched inserts in one transaction per run. Record
the full-scale timing in `operations.md`.

**S4 — Admit-card generation with a worker killed.**
Bulk run enqueues one job per candidate, `jobKey = card:{candidateId}:{cardVersion}`.
Worker renders PDF (pdfkit: photo placeholder, centre, shift, QR with verify URL
+ card id), puts to MinIO at a deterministic key, then upserts the card row
(unique on `(candidateId, cardVersion)`). Runner: start run, kill
`admitcard-worker` mid-way (`docker kill`), restart it. Pass: cards = candidates,
no duplicate rows or objects, no gaps; a sweep compares allocated candidates vs
cards and re-enqueues gaps. Default scale for this scenario: 20,000 cards;
full-scale throughput extrapolated and reported honestly.

**S7 — Resumable upload + duplicate batch.**
Protocol: `POST /scan/batches` with client `batchId` and manifest
`[{sheetId, sha256, bytes}]` (idempotent on `batchId`) →
`PUT /scan/batches/{batchId}/sheets/{sheetId}` (idempotent; hash checked) →
`GET /scan/batches/{batchId}` returns missing sheets so the hub resumes →
`POST .../complete`. Sim hub switches: `breakAfterN`, `uploadTwice`,
`corruptRate`, `unreadableRate`. Pass: every manifest sheet stored once and
scored once (invariant 4) despite a broken upload and a duplicate batch.

**S10 — Revised key: change 3 answers, drop 1 question.**
Runner: publish provisional key → score → publish revised key v2 for one shift.
Pass: every sheet in that shift has a v2 score, normalisation version advanced,
result revision 2 prepared with reason, and for a sampled candidate the
"why changed" response lists exactly the affected questions. Invariant 5:
every mark row references `sheetId`, `keyVersion`, `normalisationVersion`.

**Property test (G4).** fast-check generates random sequences of payment events
(create order, callback success/failure, duplicate callback, status query
disagreeing, timeouts, retries, out-of-order delivery) against the payment
module with a real Postgres; asserts invariant 1 after every step. Allocation
determinism (invariants 2–3) gets a second property test if time allows.

**Load test.** k6 or autocannon (builder's call, one tool) against the result
lookup endpoint at a scaled-down size; report RPS, p95, and where it breaks.

## 8. Testing approach

- Unit: pure functions (allocation, marking, normalisation, diff) with vitest.
- Integration: each service's tests run against real Postgres/Redis/MinIO from
  the compose stack (`docker compose run --rm tests`).
- Scenarios: the runner (above), deterministic from `--seed`.
- Every invariant has a named check function used by both tests and runner.

## 9. Build order and parallel work

Phase 0 (sequential, small): monorepo + shared package + compose skeleton
(Postgres with per-service DBs, RabbitMQ, Redis, MinIO, migrate, seed) + clock +
logging + outbox/inbox + one event flowing end to end.

Phase 1 (parallel worktrees, each owns its own service folder):
- T-A `registration` + `sim-gateway` → S1 + property test.
- T-B `exam-ops` allocation worker → S2.
- T-C `exam-ops` admit-card worker (after T-B merges, same service) → S4.
- T-D `evaluation` scan ingest + `sim-hub` → S7.
- T-E `evaluation` scoring, keys, normalisation, rescore saga (after T-D) → S10.

Phase 2: scenario runner wiring, web UI (plain), docs, deploy, video, then
stretch list.

## 10. Left to the builder

PDF layout, exact table schemas, outbox relay in-process vs
separate container, k6 vs autocannon, UI layout, demo seed sizes beyond those
stated.

## 10a. Brief reference: invariants and scenarios (paraphrased)

The brief PDF is not in the repo; builders work from this list.

Invariants (must hold under any concurrency, retry, restart, reordering):
1. Exam fee charged at most once per applicant; upheld objection refunded exactly once.
2. No centre-shift gets more candidates than seats.
3. Each candidate holds exactly one seat; rerunning allocation on the same data gives the same result.
4. No answer sheet lost or scored twice, however often uploaded.
5. Every mark traces to its sheet image, answer-key version and normalisation version.
6. Publish only when every sheet is scored against the final key; nobody sees results before the announced minute.
7. Published results never change silently: each correction is a numbered revision with a reason, visible to the candidate and affected departments.
8. A replaced/withdrawn admit card or selection shows invalid everywhere, including its QR.
9. Every candidate is notified via at least one channel; never the same notification twice on one channel.
10. Nobody sees another candidate's personal details, photo or answer sheet.

Scenarios: 1 payment timeout + duplicate success callback (one an hour late) ·
2 allocation for 9 lakh, no overfill, accessibility met, identical rerun ·
3 centre of 900 cancels 3 days before: move only them, reissue cards, old invalid, notify once ·
4 admit-card bulk run, worker killed halfway, no gaps/dupes ·
5 photo update regenerates only that card, ahead of bulk ·
6 downloads during generation show status, nothing falls over ·
7 hub upload breaks and resumes; another hub uploads same batch twice ·
8 3,000 unreadable sheets to human review; scoring waits only when it must ·
9 12,000 paid objections, upheld refunded exactly once ·
10 revised key changes 3 answers + drops 1 question: rescore, renormalise, explain changes ·
11 scoring worker crashes mid-rescore of 3 lakh sheets ·
12 results live at the announced minute; lookups work at peak with scoring down ·
13 9 lakh SMS at 100/s with 2% silent drops; unreached found and reached another way, no dupes ·
14 one shift's normalisation wrong after publication: corrected revision, ranks change, departments notified incl. one down for a day ·
15 attendance arrives late/out of order; sheet for an absent candidate flagged, not scored ·
16 corrupt sheet image doesn't block the queue; someone is told ·
17 an event type changes shape; old and new versions run side by side ·
18 merit list deleted and rebuilt from history, matching the published one.

## 11. Open questions (to email Algohire; decisions above stand if unanswered)

- Q1. How is a candidate's shift chosen — any rule, or ours to define?
- Q2. Does a scribe occupy an extra seat in the centre's capacity?
- Q3. Population or sample SD for normalisation; "overall" = all shifts' present candidates?
- Q4. Waiver eligibility — self-declared at application, or verified by the board?
- Q5. Objection fee per question: refunded if *any* objection on that question is upheld, or only the objector's specific claim?
- Q6. Applicants not placeable in any of their 3 districts — unallocated, or nearest district?
