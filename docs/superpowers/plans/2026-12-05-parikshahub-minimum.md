# ParikshaHub (Minimum level) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> **In this project:** each task is dispatched to Codex in its own git worktree (see the user's CLAUDE.md). Tasks marked *parallel group* run at the same time.

**Goal:** Ship the Algohire "Minimum" level: one-command stack, 3 services + 4 worker kinds on RabbitMQ, scenarios 1, 2, 4, 7, 10 passing as automated tests and through a seeded scenario runner.

**Architecture:** pnpm monorepo. Three Express/TypeScript services (`registration`, `exam-ops`, `evaluation`), each with its own Postgres database + Drizzle migrations, a transactional outbox relayed to a RabbitMQ topic exchange, an inbox for idempotent consumption, and worker processes (same image, different command) consuming durable RabbitMQ work queues with retry/back-off/dead-letter. Simulators for the payment gateway and scanning hub. Files in MinIO. Redis for test clock, scenario lock, cache.

**Tech Stack:** Node 22, pnpm 9, TypeScript 5, Express 5, Drizzle ORM + drizzle-kit + `pg`, `amqplib`, `ioredis`, `zod`, `pino`, `jsonwebtoken`, `decimal.js`, `@aws-sdk/client-s3`, `pdfkit`, `qrcode`, `vitest`, `fast-check`, `autocannon`, React + Vite. Docker Compose.

**Spec:** `docs/superpowers/specs/2026-12-05-parikshahub-design.md` (read sections 5, 6 and 7 before any task).

## Global Constraints

- No service imports another service's code or connects to another service's database. Cross-service data only via events or public HTTP.
- Each service DB user has grants only on its own database: `registration_db`, `examops_db`, `evaluation_db` (+ `_test` twins for tests).
- Money is integer paise. Exam fee = `50000`. Objection fee = `10000` (stretch).
- Marks are integer quarter-points: correct `+4`, wrong `-1`, blank `0`, dropped `+4`.
- Normalised marks: `decimal.js`, population SD, round half-up to 2 dp, stored as `numeric(8,2)`; if shift SD = 0 → normalised = overall mean.
- Every state change that other services care about writes an outbox row in the same transaction. Outbox rows are never deleted.
- Every consumer of events dedupes via the inbox table in the same transaction as its state change; ack only after commit.
- Every job carries a deterministic `jobKey`; the job's result has a DB unique constraint on it.
- Every log line, outbox event and job carries `correlationId`.
- Time comes only from `clock.now()` (shared package). No `new Date()` / `Date.now()` in service or worker code.
- Ports: registration `3001`, exam-ops `3002`, evaluation `3003`, sim-gateway `4001`, sim-hub `4002`, web `8080`, RabbitMQ `5672`/`15672`, Postgres `5432`, Redis `6379`, MinIO `9000`/`9001`.
- Admin/test endpoints (`/admin/*`) are mounted only when `ADMIN_ENABLED=true` (on in dev/demo, documented).
- Demo credentials live in `infra/seed/demo-users.json` and the README; no real personal data anywhere.
- IDs: `applicantId` = `A` + 7 digits; `rollNumber` = `R` + 7 digits; `sheetId` = `S{shift}-{rollNumber}`; `questionId` = `S{shift}-Q{nnn}`; `optionId` = `{questionId}-{A|B|C|D}`.

## Review Focus

1. A gateway callback with a bad HMAC signature or unknown order → `401`/`404`, no state change, no event. (test in Task 3)
2. A sheet PUT for a `sheetId` not in that batch's manifest, or whose body hash ≠ manifest hash → `404`/`409`, nothing stored. (Task 5)
3. A candidate token requesting another applicant's admit card, marks or diff → `403`. (Tasks 6, 7)
4. Total seats < settled applicants → surplus applicants land in `unallocated` with reason `NO_CAPACITY_IN_PREFERENCES`; no centre-shift overfilled. (Task 4)
5. Answer-key publish with ≠150 entries, unknown `questionId`, or option not belonging to its question → `422`, no key version created, no event. (Task 7)

---

## File Structure

```
package.json  pnpm-workspace.yaml  tsconfig.base.json  .env.example
docker-compose.yml   docker-compose.test.yml (tests/scenarios/loadtest profiles)
infra/postgres/init.sql                 per-service DBs + users + _test twins
infra/rabbitmq/definitions.json + rabbitmq.conf
infra/seed/demo-users.json
packages/shared/src/
  envelope.ts   outbox.ts   inbox.ts   rabbit/{connection,topology,jobs,events}.ts
  clock.ts  logger.ts  correlation.ts  auth.ts  admin.ts  ids.ts  index.ts
services/<svc>/
  Dockerfile  package.json  drizzle.config.ts  drizzle/ (migrations)
  src/db/{schema,client}.ts  src/app.ts  src/server.ts  src/routes/*.ts
  src/domain/*.ts (pure logic)   src/workers/*.ts   src/consumers/*.ts
  src/invariants.ts   src/seed.ts
  test/*.test.ts (unit)  test/*.int.test.ts (needs infra)
simulators/gateway/src/{server,state}.ts      simulators/hub/src/{server,generate}.ts
tools/scenarios/src/{cli,context,invariants,docker}.ts  src/scenarios/s{N}.ts
tools/loadtest/src/results-lookup.ts
apps/web/ (Vite)
```

Test commands (run from repo root):
- Unit: `pnpm --filter <pkg> test:unit`
- Integration: `docker compose up -d postgres rabbitmq redis minio && pnpm --filter <pkg> test:int`
- Everything in containers: `docker compose --profile test run --rm tests`

---

## Phase 0 — sequential

### Task 1: Monorepo + shared package

**Files:**
- Create: `package.json`, `pnpm-workspace.yaml`, `tsconfig.base.json`, `.env.example`, `packages/shared/**`
- Test: `packages/shared/test/{envelope,clock,inbox,outbox,jobs}.test.ts`

**Interfaces — Produces (exact, every later task uses these):**
```ts
// envelope.ts
export interface EventEnvelope<P = unknown> {
  eventId: string; type: string; version: number; occurredAt: string;
  producer: 'registration' | 'exam-ops' | 'evaluation';
  correlationId: string; causationId: string | null;
  aggregateId: string; aggregateSeq: number; payload: P;
}
export function makeEvent<P>(a: Omit<EventEnvelope<P>, 'eventId' | 'occurredAt'>, clock: Clock): EventEnvelope<P>;
export function routingKey(e: Pick<EventEnvelope, 'producer' | 'type' | 'version'>): string; // "registration.FeeSettled.v1"

// clock.ts
export interface Clock { now(): Date }
export function redisClock(redis: Redis, opts?: { refreshMs?: number }): Clock & { setOffsetMs(ms: number): Promise<void>; stop(): void };
export function fixedClock(start: Date): Clock & { advance(ms: number): void };

// outbox.ts  (Drizzle, node-postgres)
export const outbox: PgTable; // id bigserial, event_id uuid unique, routing_key text, body jsonb, created_at, published_at null
export async function appendOutbox(tx: PgTx, e: EventEnvelope): Promise<void>;
export function startOutboxRelay(o: { db: PgDb; rabbit: RabbitConn; batchSize?: number; pollMs?: number; log: Logger }): { stop(): Promise<void> };
// relay: SELECT ... WHERE published_at IS NULL ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED; publish with confirms; set published_at.

// inbox.ts
export const processedEvents: PgTable; // (consumer text, event_id uuid) PK, processed_at
export async function handleOnce(tx: PgTx, consumer: string, eventId: string): Promise<boolean>; // false = already processed

// rabbit/*
export async function connectRabbit(url: string): Promise<RabbitConn>; // confirm channel inside
export async function declareJobQueue(c: RabbitConn, queue: string): Promise<void>;
  // durable, x-max-priority 10, DLX; retry queues `${queue}.retry.{1s,5s,30s,2m,10m}` (TTL → back to queue); `${queue}.dead`
export async function publishJob<T>(c: RabbitConn, queue: string, job: { jobKey: string; payload: T; priority?: number; correlationId: string }): Promise<void>;
export function consumeJobs<T>(c: RabbitConn, queue: string,
  handler: (job: { jobKey: string; payload: T; attempt: number; correlationId: string }) => Promise<void>,
  opts?: { prefetch?: number; maxAttempts?: number /*5*/; log: Logger }): Promise<{ stop(): Promise<void> }>;
  // ack after handler resolves; on throw → republish to next retry queue with attempt+1; after maxAttempts → `.dead` + log.error
export async function consumeEvents(c: RabbitConn, consumerName: string, bindings: string[],
  handler: (e: EventEnvelope) => Promise<void>, opts: { log: Logger; upcasters?: Upcasters }): Promise<{ stop(): Promise<void> }>;
  // queue `${consumerName}.events` bound to exchange `events`; same retry/dead scheme; unknown newer versions → handler not called, message parked (logged + acked to `${consumerName}.parked`)
export async function listDead(c: RabbitConn, queue: string, limit: number): Promise<unknown[]>;

// logger.ts / correlation.ts
export function createLogger(service: string): Logger; // pino JSON
export function correlationMiddleware(): RequestHandler; // reads/creates x-correlation-id, sets res header, req.log child
// auth.ts
export type Role = 'candidate' | 'admin' | 'finance' | 'expert' | 'hub' | 'department';
export function signToken(p: { sub: string; role: Role }): string;
export function requireRole(...roles: Role[]): RequestHandler; // 401 no/invalid token, 403 wrong role; sets req.user
// admin.ts
export interface InvariantResult { id: string; name: string; ok: boolean; details?: unknown }
export function mountAdmin(app: Express, o: { reset(): Promise<void>; invariants(): Promise<InvariantResult[]>; clock: ReturnType<typeof redisClock>; extra?: Router }): void;
  // only if ADMIN_ENABLED=true: POST /admin/reset, GET /admin/invariants, POST /admin/clock {offsetMs}, GET /admin/dlq?queue=
// ids.ts
export const fmtApplicantId: (n: number) => string; export const fmtRoll: (n: number) => string;
export const sheetId: (shift: number, roll: string) => string; export const questionId: (shift: number, n: number) => string;
export const optionId: (q: string, o: 'A'|'B'|'C'|'D') => string;
```

- [ ] **Step 1: Write failing unit tests**
  - `routingKey({producer:'registration',type:'FeeSettled',version:1}) === 'registration.FeeSettled.v1'`
  - `fixedClock(new Date('2026-12-06T10:00:00Z'))`, `advance(3_600_000)` → `now().toISOString() === '2026-12-06T11:00:00.000Z'`
  - ids: `fmtRoll(1234) === 'R0001234'`, `sheetId(1,'R0001234') === 'S1-R0001234'`, `optionId(questionId(2,7),'C') === 'S2-Q007-C'`
- [ ] **Step 2: Write failing integration tests** (`test:int`, real Postgres + RabbitMQ)
  - `handleOnce` returns `true` then `false` for the same `(consumer, eventId)`.
  - outbox: append 3 events in a tx that **rolls back** → relay publishes 0; append 3 committed → consumer bound to `#` receives exactly 3, all rows have `published_at`.
  - jobs: handler throws twice then succeeds → handler called 3 times, message acked; handler always throws with `maxAttempts: 3` (use a test-only short retry ladder via env `RETRY_DELAYS_MS=10,10,10`) → one message in `${queue}.dead`.
  - priority: publish 50 jobs priority 1 then 1 job priority 9 with prefetch 1 consumer started after publishing → the priority-9 job is among the first 2 handled.
  - `redisClock`: `setOffsetMs(3_600_000)` → after refresh, `now()` ≥ real time + 59 min.
- [ ] **Step 3: Run tests → FAIL**: `pnpm --filter @ph/shared test:unit && pnpm --filter @ph/shared test:int`
- [ ] **Step 4: Implement `packages/shared`** per the interfaces. `RETRY_DELAYS_MS` env overrides the ladder (default `1000,5000,30000,120000,600000`).
- [ ] **Step 5: Run tests → PASS**
- [ ] **Step 6: Commit** `feat(shared): event envelope, outbox/inbox, RabbitMQ jobs and events, clock, auth`

---

### Task 2: Docker Compose stack, service skeletons, scenario-runner skeleton

**Depends on:** Task 1.

**Files:**
- Create: `docker-compose.yml`, `docker-compose.test.yml`, `infra/postgres/init.sql`, `infra/rabbitmq/{definitions.json,rabbitmq.conf}`, `infra/seed/demo-users.json`
- Create per service (`registration`, `exam-ops`, `evaluation`): `Dockerfile`, `package.json`, `drizzle.config.ts`, `src/{app,server,invariants,seed}.ts`, `src/db/{schema,client}.ts` (empty domain tables, includes `outbox` + `processed_events` from shared), first migration
- Create: `simulators/gateway`, `simulators/hub` skeletons (`GET /health`)
- Create: `tools/scenarios/src/{cli,context,invariants,docker}.ts`, `tools/scenarios/src/scenarios/s0-smoke.ts`
- Test: `tools/scenarios/src/scenarios/s0-smoke.ts` (run against stack)

**Interfaces — Produces:**
- Compose services: `postgres`, `rabbitmq`, `redis` (`appendonly yes`), `minio` + `minio-init` (creates buckets `sheets`, `admit-cards`), `migrate` (one-shot, runs every service's `db:migrate`), `seed` (one-shot, runs every service's `seed`), `registration`, `exam-ops`, `evaluation` (API, each also runs its outbox relay in-process), `payment-reconcile-worker`, `allocation-worker`, `admitcard-worker`, `scan-ingest-worker`, `scoring-worker` (each `command: node dist/workers/<name>.js`; Tasks 3–7 fill them in, until then they start and idle), `sim-gateway`, `sim-hub`, `web`. Startup order via healthchecks + `service_completed_successfully` on `migrate` and `seed`.
- Profiles in `docker-compose.test.yml`: `tests` (runs `pnpm -r test:unit && pnpm -r test:int`), `scenarios` (entry `node tools/scenarios/dist/cli.js`), `loadtest`. `scenarios` mounts `/var/run/docker.sock` and has the docker CLI.
- Scenario runner API:
```ts
// context.ts
export interface Ctx { seed: number; scale: 'small' | 'full'; rng: () => number; // seeded (mulberry32)
  api: { registration: Http; examOps: Http; evaluation: Http; gateway: Http; hub: Http }; // admin-token pre-attached
  docker: { kill(svc: string): Promise<void>; start(svc: string): Promise<void>; scale(svc: string, n: number): Promise<void> };
  setClockOffsetMs(ms: number): Promise<void>; // calls /admin/clock on all three services
  waitFor(pred: () => Promise<boolean>, o: { timeoutMs: number; label: string }): Promise<void>;
  log(msg: string, data?: unknown): void }
export interface Scenario { id: number; title: string; run(ctx: Ctx): Promise<void> }
// cli.ts: --scenario N|all --seed S --scale small|full ; acquires Redis lock `scenario:lock`;
//   POST /admin/reset on all services; runs scenario; then invariants.ts checkAll(ctx) → prints table;
//   exit 1 if scenario threw or any invariant failed; always resets clock offset to 0 and releases lock.
// Scenarios auto-discovered from src/scenarios/s*.ts (no central registry file → no merge conflicts).
```
- [ ] **Step 1: Write `s0-smoke`**: calls `/health` on all 5 HTTP components, calls `/admin/invariants` on the 3 services, asserts all `ok`.
- [ ] **Step 2: Run** `docker compose up -d --build && docker compose --profile scenarios run --rm scenarios --scenario 0 --seed 1` → FAIL (nothing built yet)
- [ ] **Step 3: Implement** compose, init SQL (users `registration`, `examops`, `evaluation`; `REVOKE CONNECT ... FROM PUBLIC`; each user `CONNECT` only on its own DB + `_test` twin), RabbitMQ definitions (exchange `events` topic durable), skeletons, runner.
- [ ] **Step 4: Verify fresh clone**: `docker compose down -v && docker compose up -d --build` reaches all healthy in < 3 min; smoke scenario → PASS, exit 0.
- [ ] **Step 5: Verify DB isolation**: `docker compose exec postgres psql -U registration -d evaluation_db -c 'select 1'` → `permission denied`.
- [ ] **Step 6: Commit** `feat: one-command docker compose stack, service skeletons, scenario runner`

---

## Phase 1 — parallel group A (Tasks 3, 4, 5 at the same time; each touches only its own folders + its own `tools/scenarios/src/scenarios/sN.ts`)

Inside a worktree, each task proves itself with its unit + integration tests (they need only Postgres/RabbitMQ/Redis/MinIO, not the other services). Scenarios 2 and 7 need other services' endpoints, so the orchestrator runs them after group A merges. Simulators and services get role tokens by signing with the shared `JWT_SECRET` (`signToken({sub:'sim-hub', role:'hub'})`).

### Task 3: Registration, payments, gateway simulator — Scenario 1 + property test

**Files:** `services/registration/src/**`, `services/registration/test/**`, `simulators/gateway/src/**`, `tools/scenarios/src/scenarios/s1.ts`

**Interfaces — Consumes:** Task 1 shared. **Produces:**
- Events: `ApplicationSubmitted` v1 `{ applicantId, name, dateOfBirth: 'YYYY-MM-DD', districtPrefs: [string,string,string], accessibility: { groundFloor: boolean; scribe: boolean }, appliedAt: ISO }`; `FeeSettled` v1 `{ applicantId, mode: 'PAID'|'WAIVED', feeOrderId: string|null, amountPaise: number }`.
- HTTP:
  - `POST /auth/login {username, password}` → `{token}` (staff from `demo-users.json`, bcrypt-free plain compare is acceptable for demo only — state it in README); candidates: `POST /auth/candidate-login {applicantId, dateOfBirth}`.
  - `POST /applications` → `201 {applicantId, token}`; body: name, dateOfBirth, districtPrefs (3 distinct of the 30 seeded district ids `D01..D30`), accessibility, `waiver: boolean`. Waiver → `FeeSettled{mode:'WAIVED', amountPaise:0}` in the same tx.
  - `POST /admin/bulk-applicants {seed, count, waiverRate}` (admin) → creates deterministic applicants + events in batches of 5,000 (runner uses this for S2).
  - `POST /applications/:id/payments` (candidate, own id) → `{feeOrderId, gatewayOrderId|null, status}`; returns the existing active order if one exists.
  - `POST /payments/callback` (gateway → us) body `{gatewayOrderId, status, signature}`; HMAC-SHA256 over `gatewayOrderId|status` with `GATEWAY_SECRET`.
  - `GET /applications/:id` (candidate own / admin) → application + fee status.
- Tables: `applicants`, `fee_orders(id, applicant_id, gateway_order_id unique null, amount_paise, status CREATED|PENDING|PAID|FAILED, created_at, updated_at)` with **partial unique index** on `applicant_id WHERE status IN ('CREATED','PENDING','PAID')`; `refunds(id, fee_order_id unique, gateway_refund_id, amount_paise, created_at)`.
- Worker `payment-reconcile-worker`: queue `payment-reconcile`, job `{feeOrderId}`, `jobKey = verify:{feeOrderId}:{attemptBucket}`; a tick (every 15 s, `clock.now()`) enqueues PENDING orders older than 2 min.
- Verification rule (spec D1/D2): only `GET {gateway}/orders/:id/status` decides. `SUCCESS` → PAID + `FeeSettled` (once, guarded by the status transition `PENDING→PAID` in one UPDATE ... WHERE status='PENDING'). If status says `SUCCESS` for an order while **another** order of the same applicant is already PAID → create refund (unique per order) via `POST {gateway}/refunds {gatewayOrderId, idempotencyKey}`.
- Gateway sim: `POST /orders {orderRef, amountPaise, callbackUrl}`, `GET /orders/:id/status`, `POST /refunds`, `GET /ledger` → `[{orderRef, capturedPaise, refundedPaise}]`, `POST /control {timeoutOnCreate?, duplicateCallback?, callbackDelayMs?, statusDisagrees?, failNext?}`, `POST /control/flush-delayed` (delivers held callbacks now), `POST /control/reset`. A timed-out create **still creates the order** (that is the real-world trap).
- Invariants (`src/invariants.ts`): `INV-1a` no applicant has >1 PAID order without a matching refund; `INV-1b` every PAID/WAIVED applicant has exactly one `FeeSettled` outbox row.

- [ ] **Step 1: Failing tests** `test/payments.int.test.ts`:
  - `callback_twice_settles_once`: create order, gateway `duplicateCallback:true` → after both callbacks: 1 PAID, 1 `FeeSettled` outbox row.
  - `timeout_then_late_callback`: `timeoutOnCreate:true` → API returns `status:'PENDING'`; reconcile job verifies → PAID; late callback (flush after clock +1h) → no change, still 1 event.
  - `status_disagrees_with_callback`: callback says SUCCESS, status says PENDING → stays PENDING (not PAID); later status SUCCESS → PAID.
  - `double_capture_refunded_once`: two orders both SUCCESS at gateway → one PAID, one refund row, gateway ledger net = 50000; re-running reconcile → still one refund.
  - Review focus 1: `bad_signature_rejected` → 401, order unchanged, no outbox row; `unknown_order_callback` → 404.
  - `candidate_cannot_pay_for_other` → 403.
- [ ] **Step 2: Failing property test** `test/payments.property.test.ts` (fast-check, ≥200 runs, seed printed on failure): commands = `{createOrder, gatewayCapture(orderIdx), callback(orderIdx, status), duplicateCallback, statusQuery(orderIdx), timeoutCreate, runReconcile, advanceClock(ms)}` against real DB + in-process gateway sim; after **every** command: INV-1a and INV-1b hold, and gateway ledger net per applicant ≤ 50000.
- [ ] **Step 3: Run** `pnpm --filter @ph/registration test:int` → FAIL
- [ ] **Step 4: Implement** routes, domain (`src/domain/payments.ts` with `verifyOrder(tx, feeOrderId)`), worker, gateway sim.
- [ ] **Step 5: Run tests → PASS**
- [ ] **Step 6: Scenario `s1.ts`**: apply → set gateway `timeoutOnCreate, duplicateCallback, callbackDelayMs: 3_600_000` → pay → `setClockOffsetMs(3_600_000)` → `flush-delayed` → waitFor PAID → assert gateway ledger net 50000 and exactly one FeeSettled (via `GET /applications/:id`). Run `docker compose --profile scenarios run --rm scenarios --scenario 1 --seed 42` → PASS twice in a row.
- [ ] **Step 7: Commit** `feat(registration): applications, idempotent fee payments, reconciliation, gateway simulator (S1)`

---

### Task 4: Exam-ops allocation — Scenario 2

**Files:** `services/exam-ops/src/{domain/allocation.ts,consumers/registration.ts,workers/allocation-worker.ts,routes/allocation.ts,routes/centres.ts,db/schema.ts,invariants.ts,seed.ts}`, `services/exam-ops/test/**`, `tools/scenarios/src/scenarios/s2.ts`

**Interfaces — Consumes:** `ApplicationSubmitted` v1, `FeeSettled` v1 (Task 3 shapes above). **Produces:**
- Event `SeatAllocated` v1 `{ applicantId, rollNumber, centreId, districtId, shift: 1|2|3, groundFloor: boolean, allocationRunId }`.
- Tables: `candidates(applicant_id pk, date_of_birth, district_prefs text[], ground_floor bool, scribe bool, applied_at, fee_settled bool, last_seq int)`; `centres(id pk 'C001', district_id, seats int, ground_floor_seats int, status ACTIVE|CANCELLED)`; `allocation_runs(id, input_hash, output_hash, kind COMMITTED|VERIFICATION, created_at, counts jsonb)`; `seat_assignments(applicant_id pk, roll_number unique, centre_id, shift, ground_floor, run_id)`; `unallocated(applicant_id pk, run_id, reason)`.
- Pure function (the heart of S2; no I/O):
```ts
export interface AllocInput { applicants: { applicantId: string; appliedAt: string; prefs: [string,string,string]; groundFloor: boolean }[];
  centres: { id: string; districtId: string; seats: number; groundFloorSeats: number }[]; shifts: 3 }
export interface AllocOutput { assignments: { applicantId: string; rollNumber: string; centreId: string; shift: number; groundFloor: boolean }[];
  unallocated: { applicantId: string; reason: 'NO_CAPACITY_IN_PREFERENCES' | 'NO_GROUND_FLOOR_IN_PREFERENCES' }[]; inputHash: string; outputHash: string }
export function allocate(input: AllocInput): AllocOutput;
```
  Algorithm (spec D3/D4): sort applicants by `(appliedAt, applicantId)`; pass 1 = groundFloor applicants, pass 2 = others. For each applicant, for each pref district in order, take the first slot in `(centreId asc, shift 1→3)` with remaining capacity (a ground-floor applicant needs a slot with remaining `groundFloorSeats` and consumes one of those **and** one of `seats`; pass 2 applicants consume only `seats`, and since pass 1 has already finished, pass 2 may take any seat still free). Roll numbers assigned after both passes in sorted order `fmtRoll(i+1)`. `inputHash` = sha256 of canonical JSON of sorted input; `outputHash` = sha256 of `applicantId,centreId,shift,rollNumber` lines sorted by applicantId.
- HTTP: `POST /admin/centres/seed {seed, capacityFactor}` (admin; 450 centres, 30 districts, seats uniform 200–1200 × factor, groundFloorSeats = 15%); `POST /allocation/runs` (admin) → `202 {runId}` enqueues job `allocation` `{runId}`, `jobKey = alloc:{runId}`; `GET /allocation/runs/:id` → `{status, kind, inputHash, outputHash, counts}`; `GET /hub/allocations?districtId=&shift=` (role hub) → `[{rollNumber, centreId, shift}]`.
- Run semantics (spec D4a): worker loads settled candidates + active centres, calls `allocate`; if a COMMITTED run with the same `inputHash` exists → record VERIFICATION run, write nothing else; else in one transaction: insert assignments (batched inserts of 5,000 or `COPY`), unallocated, run row, and one `SeatAllocated` outbox row per assignment.
- Invariants: `INV-2` no `(centre, shift)` count > seats, no ground-floor count > groundFloorSeats; `INV-3a` each settled candidate in exactly one of assignments/unallocated for the committed run; `INV-3b` every VERIFICATION run's outputHash = the COMMITTED run's; `INV-3c` every groundFloor candidate assigned has `ground_floor = true`.

- [ ] **Step 1: Failing unit tests** `test/allocation.test.ts`:
  - `deterministic`: same input twice → identical `outputHash`; shuffled input array → identical `outputHash`.
  - `never_overfills`: random inputs (fast-check, 100 runs, 1–3 districts, 1–5 centres, seats 1–20) → per (centre, shift) count ≤ seats; ground-floor count ≤ groundFloorSeats; every applicant appears exactly once across assignments ∪ unallocated.
  - `ground_floor_first`: 1 centre, seats 2, groundFloorSeats 1, applicants [early normal, late ground-floor] → ground-floor applicant gets the ground-floor seat.
  - `preference_then_time`: earlier applicant gets pref-1 district when only one seat remains.
  - Review focus 4: `surplus_goes_unallocated`: capacity 5 slots, 8 applicants → 5 assigned, 3 `NO_CAPACITY_IN_PREFERENCES`.
- [ ] **Step 2: Failing int test** `test/allocation.int.test.ts`: feed 1,000 events via `consumeEvents` handler directly (including duplicates and an out-of-order older `aggregateSeq`) → run → run again → second run is VERIFICATION with same hash; exactly 1,000 SeatAllocated+unallocated; outbox has one SeatAllocated per assignment.
- [ ] **Step 3: Run → FAIL**: `pnpm --filter @ph/exam-ops test:unit && pnpm --filter @ph/exam-ops test:int`
- [ ] **Step 4: Implement**. Performance target: `allocate` for 900,000 applicants / 450 centres < 20 s in-process (index free slots per district; do not scan all centres per applicant).
- [ ] **Step 5: Run → PASS**, plus `pnpm --filter @ph/exam-ops bench:alloc` printing time for 900k (record number for `operations.md`).
- [ ] **Step 6: Helper + scenario.** Create `tools/scenarios/src/helpers/setupAllocated.ts`: `export async function setupAllocated(ctx: Ctx, o: { applicants: number; capacityFactor?: number }): Promise<{ runId: string }>` (centres seed → registration `bulk-applicants` → wait settled → allocation run → wait COMPLETE). Scenario `s2.ts` (needs Task 3's `bulk-applicants`, so it is **run** by the orchestrator after group A merges): centres seed (`capacityFactor`: small = 0.06, full = 1.0) → `bulk-applicants` (small 50,000, full 900,000; groundFloor 2%, waiver 10%) → waitFor exam-ops to have all candidates settled → run allocation → waitFor done → run again → assert kinds COMMITTED + VERIFICATION and equal hashes; invariants run by CLI. Run `--scenario 2 --seed 42` → PASS.
- [ ] **Step 7: Commit** `feat(exam-ops): deterministic seat allocation with accessibility-first passes (S2)`

---

### Task 5: Evaluation scan upload + ingest, hub simulator — Scenario 7

**Files:** `services/evaluation/src/{routes/scan.ts,routes/review.ts,routes/shifts.ts,domain/scanRecord.ts,consumers/examops.ts,workers/scan-ingest-worker.ts,storage.ts,db/schema.ts,invariants.ts,seed.ts}`, `services/evaluation/test/**`, `simulators/hub/src/**`, `tools/scenarios/src/scenarios/s7.ts`

**Interfaces — Consumes:** `SeatAllocated` v1, `ApplicationSubmitted` v1 (store only `applicantId`, `dateOfBirth`). **Produces:**
- Tables: `roster(roll_number pk, applicant_id, shift, centre_id, district_id, date_of_birth, attendance PRESENT|ABSENT|UNKNOWN)`; `scan_batches(batch_id pk, hub_id, manifest jsonb, status OPEN|COMPLETE, created_at)`; `sheets(sheet_id pk, roll_number, shift, object_key, sha256, status RECEIVED|READY|NEEDS_REVIEW|CORRUPT, review_reason text null, first_batch_id)`; `sheet_conflicts(id, sheet_id, batch_id, sha256, created_at)`; `sheet_responses(sheet_id pk, responses jsonb, source SCANNER|MANUAL, reviewer text null)`; `shifts(shift pk, status OPEN|CLOSED, closed_at)`; `questions(id pk, shift, options text[4], seq int)`.
- Scan record shape and validation rules: spec D6 verbatim. Pure:
```ts
export type ValidationResult = { ok: true; responses: { questionId: string; optionId: string | null }[] }
  | { ok: false; kind: 'CORRUPT' | 'NEEDS_REVIEW'; reason: string };
export function parseScanRecord(raw: Buffer, ctx: { expectedSheetId: string; questionsByShift: Map<number, Set<string>>; optionsByQuestion: Map<string, Set<string>>; roster: { shift: number } | undefined }): ValidationResult;
```
  CORRUPT = not JSON / not an object. NEEDS_REVIEW reasons: `UNREADABLE`, `WRONG_COUNT`, `UNKNOWN_QUESTION`, `DUPLICATE_QUESTION`, `FOREIGN_OPTION`, `ROLL_NOT_IN_SHIFT`, `SHEET_ID_MISMATCH`.
- HTTP (role hub unless noted):
  - `POST /scan/batches {batchId, hubId, sheets:[{sheetId, sha256, bytes}]}` → `201` new / `200` existing (same batchId) with `{batchId, missing: string[]}`.
  - `PUT /scan/batches/:batchId/sheets/:sheetId` raw body (≤64 KB) → `201` stored, `200` already stored with same hash (from any batch), `404` sheetId not in this manifest, `409` body sha256 ≠ manifest sha256. If the sheet already exists with a **different** hash → `202` and a `sheet_conflicts` row + sheet → NEEDS_REVIEW (`HASH_CONFLICT`).
  - `GET /scan/batches/:batchId` → `{status, received, missing}`.
  - `POST /scan/batches/:batchId/complete` → enqueues `scan-ingest` jobs for received sheets, `jobKey = ingest:{sheetId}:{sha256}`.
  - `GET /review-queue` (admin) → NEEDS_REVIEW sheets; `POST /sheets/:sheetId/review` (admin) body = corrected scan record → validated with the same function, stored with `source MANUAL, reviewer`.
  - `POST /shifts/:shift/close` (admin) → marks roster rows with no sheet `ABSENT`, shift CLOSED.
- Object key: `sheets/{shift}/{sheetId}.json` in bucket `sheets`. Object written **before** the sheet row commits; an object without a row is harmless and overwritten by a retry (same key, same bytes).
- Worker `scan-ingest-worker`: reads object, `parseScanRecord`; CORRUPT → throw a `NonRetryableError` → straight to `scan-ingest.dead` + `log.error({sheetId, correlationId}, 'corrupt sheet')`, sheet status CORRUPT; NEEDS_REVIEW → status + reason; ok → `sheet_responses` + READY. Then publishes `scoring` job **only if Task 7's `scoreIfKeyExists` hook is present** — define now as an exported no-op `afterSheetReady(sheetId: string): Promise<void>` in `src/domain/hooks.ts`; Task 7 replaces its body.
- Hub sim: `POST /run {seed, hubId, districtId, shift, batchSize}` → fetches roster from exam-ops `GET /hub/allocations`, generates records deterministically from `hash(seed, rollNumber)` (per-candidate ability; ~5% blanks), uploads batches; `POST /control {breakAfterN?, uploadTwice?, unreadableRate?, invalidRate?, corruptRate?}`; `GET /runs/:id` progress. On a break it stops; calling `POST /run` again with the same args resumes via `GET /scan/batches/:id` missing list. `uploadTwice` re-sends the same sheets under a **new** batchId (the second-hub case).
- Seed: `questions` for shifts 1–3 (150 each, 4 options) from a fixed seed.
- Invariants: `INV-4a` every sheet in any manifest whose upload was accepted exists exactly once in `sheets`; `INV-4b` every sheet row has an object in MinIO with matching sha256 (sampled 500 in `small` scale, all in tests); `INV-4c` no sheet READY without `sheet_responses`.

- [ ] **Step 1: Failing unit tests** `test/scanRecord.test.ts`: one test per CORRUPT/NEEDS_REVIEW reason above + a valid record → ok with 150 responses; `optionId: null` accepted as blank.
- [ ] **Step 2: Failing int tests** `test/scan.int.test.ts`:
  - `resume_after_break`: manifest of 100, upload 40, `GET` → 60 missing, upload rest, complete → 100 sheets, 100 ingest jobs processed once.
  - `same_batch_twice_different_batchId`: second batch with same 100 sheets → 0 new rows, all PUTs 200.
  - `same_sheet_different_hash` → 202, conflict row, NEEDS_REVIEW.
  - Review focus 2: `sheet_not_in_manifest` → 404; `hash_mismatch` → 409; nothing in MinIO or DB for either.
  - `corrupt_goes_to_dead_and_doesnt_block`: 1 corrupt among 20 → 19 READY, 1 CORRUPT, 1 message in `scan-ingest.dead`.
  - `redelivered_ingest_job_is_noop`: publish the same ingest job twice → one `sheet_responses` row.
- [ ] **Step 3: Run → FAIL**: `pnpm --filter @ph/evaluation test:unit && pnpm --filter @ph/evaluation test:int`
- [ ] **Step 4: Implement**.
- [ ] **Step 5: Run → PASS**
- [ ] **Step 6: Scenario `s7.ts`**: write it against `setupAllocated(ctx, { applicants: 3000 })` (defined in Task 4); it can only be **run** after group A is merged, so the orchestrator runs it then → hub A `breakAfterN: 500` run → assert partial → resume run → hub B `uploadTwice` same district → waitFor all READY → assert sheet count = roster present count, no duplicates. `--scenario 7 --seed 42` → PASS.
- [ ] **Step 7: Commit** `feat(evaluation): resumable idempotent scan uploads, validation, review queue, hub simulator (S7)`

---

## Phase 1 — parallel group B (after group A is merged; Tasks 6 and 7 at the same time)

### Task 6: Admit cards — Scenario 4

**Files:** `services/exam-ops/src/{domain/admitCard.ts,workers/admitcard-worker.ts,routes/admitCards.ts,routes/verify.ts,storage.ts}`, schema additions + migration, `services/exam-ops/test/admitcards*.test.ts`, `tools/scenarios/src/scenarios/s4.ts`

**Interfaces — Consumes:** `seat_assignments` (same service), shared jobs. **Produces:**
- Tables: `admit_cards(card_id uuid pk, applicant_id, card_version int, roll_number, centre_id, shift, object_key, status VALID|INVALID, invalid_reason null, created_at)`, unique `(applicant_id, card_version)`; `admitcard_runs(id, expected int, status RUNNING|COMPLETE, created_at)`; `job_ledger(job_key pk, run_id, status QUEUED|DONE, updated_at)`.
- Events: `AdmitCardIssued` v1 `{applicantId, cardId, cardVersion, rollNumber}`, `AdmitCardInvalidated` v1 `{applicantId, cardId, reason}`.
- Worker job `{applicantId, cardVersion, runId}`, `jobKey = card:{applicantId}:{cardVersion}`, queue `admitcard`, bulk priority 1 (urgent 9 reserved for S5). Order inside the job: render PDF (pdfkit; generated initials avatar as photo; centre, shift, roll; QR = `${PUBLIC_URL}/verify/card/{cardId}` where `cardId = uuidv5(jobKey, NAMESPACE)` so retries produce the same id) → `PutObject admit-cards/{applicantId}/v{cardVersion}.pdf` → one tx: insert card ON CONFLICT DO NOTHING + ledger DONE + outbox `AdmitCardIssued` (only if inserted).
- HTTP: `POST /admin/admit-cards/runs` → `202 {runId}` (inserts ledger rows + publishes jobs in chunks); `GET /admin/admit-cards/runs/:id` → `{expected, done, missing}`; `POST /admin/admit-cards/runs/:id/sweep` → re-publishes jobs for ledger rows still QUEUED and older than 60 s; `GET /admit-cards/me` (candidate) → `{status: 'NOT_ALLOCATED'|'QUEUED'|'READY'|'INVALID', downloadUrl?}`; `GET /admit-cards/me/pdf` streams own PDF; `GET /verify/card/:cardId` (public) → `{valid, rollNumber, centreId, shift, cardVersion}` — no name, DOB, or photo.
- Invariants: `CARD-1` exactly one VALID card per assigned candidate when a run is COMPLETE; `CARD-2` no `(applicant_id, card_version)` duplicates (enforced) and object count in `admit-cards/` = card rows (checked in tests); `INV-8` every INVALID card's verify endpoint returns `valid:false`.

- [ ] **Step 1: Failing tests**:
  - `job_retry_is_idempotent`: run the handler twice for the same job → 1 row, 1 object, 1 event, same cardId.
  - `crash_after_upload_before_commit` (throw injected after PutObject) → retry → 1 row, object overwritten not duplicated.
  - `sweep_fills_gaps`: 100 ledger rows, process 60, drop the rest from the queue (purge) → sweep → 100 cards.
  - `verify_invalid_card` → `valid:false`.
  - Review focus 3: candidate A requesting `/admit-cards/me/pdf` gets only A's; any attempt with B's cardId on a candidate route → 403.
- [ ] **Step 2: Run → FAIL**; **Step 3: Implement**; **Step 4: Run → PASS**
- [ ] **Step 5: Scenario `s4.ts`**: setupAllocated (small 20,000 / full 900,000) → `scale admitcard-worker 2` → start run → waitFor done ≥ 40% → `docker.kill('admitcard-worker')` (kills all replicas) → wait 5 s → `docker.start` → waitFor run COMPLETE (sweep called every 30 s by the runner while waiting) → assert expected = cards = objects, 0 duplicates. Record cards/second for `operations.md`. `--scenario 4 --seed 42` → PASS.
- [ ] **Step 6: Commit** `feat(exam-ops): crash-safe admit card generation with sweep and QR verify (S4)`

---

### Task 7: Answer keys, scoring, normalisation, rescore saga, result revisions — Scenario 10

**Files:** `services/evaluation/src/{domain/scoring.ts,domain/normalise.ts,domain/merit.ts,domain/diff.ts,domain/hooks.ts,routes/keys.ts,routes/results.ts,workers/scoring-worker.ts,saga/rescore.ts}`, schema + migration, `services/evaluation/test/{scoring,normalise,merit,diff}.test.ts`, `services/evaluation/test/rescore.int.test.ts`, `tools/scenarios/src/scenarios/s10.ts`

**Interfaces — Consumes:** Task 5 tables (`sheets`, `sheet_responses`, `questions`, `roster`, `shifts`), `afterSheetReady` hook. **Produces:**
- Tables: `answer_keys(shift, version, status PROVISIONAL|FINAL, answers jsonb, reason text, created_at)` pk `(shift, version)`; `scores(sheet_id, key_version, shift, raw_qp int, correct int, wrong int, blank int, outcomes jsonb, source_object_key, source_sha256, created_at)` pk `(sheet_id, key_version)`; `rescore_runs(id, shift, key_version, expected int, status IN_PROGRESS|COMPLETE)`; `normalisation_versions(version pk, key_versions jsonb, stats jsonb, created_at)`; `candidate_marks(normalisation_version, roll_number, raw_qp, normalised numeric(8,2), wrong int, score_sheet_id, score_key_version)` pk `(normalisation_version, roll_number)`; `result_revisions(revision pk, normalisation_version, reason, publishable bool, created_at)`; `candidate_results(revision, roll_number, normalised, rank int)` pk `(revision, roll_number)`.
- Pure functions:
```ts
export type Key = Record<string, string[] | 'DROPPED'>; // questionId -> accepted optionIds
export interface Outcome { questionId: string; optionId: string | null; result: 'CORRECT'|'WRONG'|'BLANK'|'DROPPED'; qp: 4|-1|0 }
export function scoreSheet(responses: { questionId: string; optionId: string | null }[], key: Key): { rawQp: number; correct: number; wrong: number; blank: number; outcomes: Outcome[] };
export function normalise(rows: { rollNumber: string; shift: number; rawQp: number }[]): { rollNumber: string; normalised: string }[]; // decimal string "123.45"
export function rankMerit(rows: { rollNumber: string; normalised: string; wrong: number; dateOfBirth: string }[]): { rollNumber: string; rank: number }[];
  // desc normalised, asc wrong, asc dateOfBirth, then asc rollNumber (final deterministic tie-break, documented)
export function explainChange(prev: { outcomes: Outcome[]; rawQp: number; normalised: string; keyVersion: number; normVersion: number },
  next: { ...same }): { changedQuestions: { questionId: string; before: Outcome; after: Outcome }[]; rawDeltaQp: number; normalisedBefore: string; normalisedAfter: string; keyVersions: [number, number]; normalisationVersions: [number, number] };
```
- HTTP: `POST /keys` (role expert) `{shift, status, reason, answers: Key}` → `201 {shift, version}`; validation = review focus 5. Emits `AnswerKeyPublished` v1 `{shift, keyVersion, status}` (outbox) and the evaluation service consumes **its own** event to start the saga (documented as the process trigger). `GET /keys/:shift` (expert/admin). `GET /results/me` (candidate) → latest revision `{revision, provisional: !publishable, raw, normalised, rank}`; `GET /results/me/changes?from=&to=` → `explainChange` output; `GET /admin/runs` → rescore runs + status.
- Scoring flow: `afterSheetReady(sheetId)` → if a key exists for the shift, publish `scoring` job `{sheetId, keyVersion}` with `jobKey = score:{sheetId}:{keyVersion}` for the **latest** key version. Worker: insert `scores` ON CONFLICT DO NOTHING; responses from `sheet_responses`; `source_object_key/sha` copied from `sheets` (INV-5).
- Saga (spec D9): on `AnswerKeyPublished(shift, v)`: create `rescore_runs(expected = READY sheets of shift)` and publish one scoring job per sheet. After each score insert, worker calls `maybeAdvance(shift)` under `pg_advisory_xact_lock(shift)`: if `count(scores where shift, key_version = v) = expected` → run COMPLETE → `maybeNormalise()`.
- `maybeNormalise()` under `pg_advisory_xact_lock(0)`: preconditions = every shift CLOSED, no sheet NEEDS_REVIEW/RECEIVED in any shift, every READY sheet has a score at its shift's latest key version, and no existing `normalisation_versions` row with the same `key_versions` map. Then compute → new normalisation version → `candidate_marks` → new `result_revisions` row (`reason` = the triggering key's reason or `'Initial provisional result'`; `publishable` = all latest keys FINAL) → `candidate_results` with ranks → outbox `NormalisationComputed` v1 and `ResultRevisionPrepared` v1 `{revision, normalisationVersion, publishable, reason}`.
- Invariants: `INV-4d` no `(sheet_id, key_version)` twice (enforced) and no sheet with an ABSENT roster row has a score; `INV-5` every `candidate_marks` row joins to a `scores` row whose `source_object_key` exists in `sheets`, and its normalisation version exists; `INV-6a` a publishable revision's normalisation used only FINAL keys and covered every READY sheet.

- [ ] **Step 1: Failing unit tests**:
  - `scoreSheet`: all 150 correct → `rawQp 600`; 10 wrong + 5 blank + rest correct → `135*4 - 10 = 530`; dropped question with blank answer → +4; multi-answer question accepts either option; null → BLANK.
  - `normalise`: hand-computed fixture of 6 candidates over 3 shifts (put the expected decimals in the test, computed with population SD, half-up); shift with SD 0 → overall mean.
  - `rankMerit`: tie on normalised → fewer wrong first; tie on both → earlier DOB first.
  - `explainChange`: key change on 3 questions + 1 dropped → exactly those 4 in `changedQuestions`.
- [ ] **Step 2: Failing int test** `rescore.int.test.ts`: seed 3 shifts × 200 READY sheets, provisional keys v1 → close shifts → revision 1 (`publishable:false`) → publish FINAL v2 for shift 1 changing 3 answers + dropping 1, FINAL unchanged for shifts 2, 3 → revision 2 `publishable:true`; every shift-1 sheet has a v2 score; each key publish may create an intermediate normalisation version, so assert only that the **latest** revision's normalisation `key_versions` = `{1:2, 2:2, 3:2}`; `/results/me/changes?from=1&to=2` for a shift-1 candidate lists ≤4 changed questions all from the changed set; kill-safety: publish all scoring jobs twice → no duplicate scores.
  - Review focus 5: `key_with_149_answers` → 422; `key_with_foreign_option` → 422; no version row, no outbox row.
  - Review focus 3: candidate B's token on A's `/results/me/changes` is impossible by route shape (`me`); assert `GET /results/R…` style routes do not exist → 404.
- [ ] **Step 3: Run → FAIL**; **Step 4: Implement**; **Step 5: Run → PASS**
- [ ] **Step 6: Scenario `s10.ts`**: setupAllocated (3,000) → hubs upload all shifts → close shifts → seed provisional keys (evaluation `seed` already created v1 PROVISIONAL with 3 deliberate errors per shift) → waitFor revision 1 → publish FINAL keys (shift 1: fix the 3 errors + drop 1; shifts 2–3 unchanged but FINAL) → waitFor revision with `publishable:true` → assert for 20 sampled candidates in shift 1 the change explanation matches recomputation from the two keys. `--scenario 10 --seed 42` → PASS.
- [ ] **Step 7: Commit** `feat(evaluation): versioned answer keys, scoring, normalisation, rescore saga, revisions (S10)`

---

## Phase 2 — after Phase 1 merged (Tasks 8 and 9 parallel)

### Task 8: Plain web UI

**Files:** `apps/web/**`, `apps/web/nginx.conf` (proxies `/api/registration/` → `registration:3001/`, `/api/exam-ops/` → `exam-ops:3002/`, `/api/evaluation/` → `evaluation:3003/`).
Screens (plain HTML forms, no design work): login (staff + candidate), candidate: application + pay + admit card status/download + results + "why changed"; admin: run allocation, admit-card run status, review queue, close shift, DLQ list; expert: publish key (JSON textarea); public: verify card by id.
- [ ] **Step 1:** Playwright-free smoke: `pnpm --filter @ph/web build` succeeds; `docker compose up -d web` and `curl -s localhost:8080/api/registration/health` → `{"ok":true}`.
- [ ] **Step 2: Commit** `feat(web): plain role-based UI`

### Task 9: Load test + OpenAPI

**Files:** `tools/loadtest/src/results-lookup.ts`, `docs/openapi.yaml`
- Load test: autocannon against `GET /api/evaluation/results/me` with a pool of 1,000 candidate tokens from a seeded dataset; steps 50/100/200/400/800 connections × 30 s; prints table (RPS, p50, p95, p99, errors) and writes `tools/loadtest/results/<date>.json`.
- OpenAPI 3.1 for every route in Tasks 3–7 with request/response schemas and the role required.
- [ ] **Step 1:** `docker compose --profile loadtest run --rm loadtest` prints the table, exit 0.
- [ ] **Step 2:** `npx @redocly/cli lint docs/openapi.yaml` → no errors.
- [ ] **Step 3: Commit** `feat(tools): result lookup load test; docs: OpenAPI spec`

### Task 10 (orchestrator, not Codex): docs + deploy + video
`docs/solution.md`, `docs/events.md`, `docs/operations.md`, README completion — written by Claude from the spec and test/bench numbers. Deploy: `docker-compose.prod.yml` (Caddy, no exposed DB/broker ports, `.env` from host) — a small Codex task once the VM exists. Video recorded by the user.

---

## Merge and verification protocol (orchestrator)

After each task's branch merges into `main`:
1. `docker compose down -v && docker compose up -d --build` → all healthy.
2. `docker compose --profile test run --rm tests` → all pass.
3. `docker compose --profile scenarios run --rm scenarios --scenario all --seed 42` → every merged scenario PASS, every invariant ok.
4. Codex review: `node "$(ls -d ~/.claude/plugins/cache/openai-codex/codex/*/ | tail -1)scripts/codex-companion.mjs" review --wait --base <pre-merge-sha>`; adversarial review for Tasks 3 (money) and 7 (marks).
