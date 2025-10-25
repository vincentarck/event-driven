# Workflow Orchestrator – Building Production-Grade Task Orchestration from Scratch

I'm building a distributed workflow orchestration system in Go—the kind of infrastructure that powers automated deployments, data pipelines, and background job processing at scale. Think of it as a mini Airflow or Temporal, but I'm building the core engine myself to deeply understand how these systems work under the hood.

**Current Status:** Phase 1 complete (core orchestration engine with worker callbacks). This is an ongoing multi-phase project where I'm progressively adding features like retries, parallel execution, and observability.

---

## Why This Project Matters

Most junior engineers can build CRUD apps. I wanted to tackle something that would push me into the territory of distributed systems, message queues, transactional consistency, and production-grade error handling. This project taught me how to think about problems the way senior engineers do—considering failure modes, debugging race conditions, and making architectural trade-offs.

**My Learning Approach:**  
I work extensively with AI agents (Claude, GitHub Copilot) as pair programming partners, but I practice **active learning**—I don't just copy-paste solutions. When Claude suggests a fix, I ask "why does this work?" and "what would break if I did X instead?" Every line of code in this codebase is something I can explain and defend in a technical interview. AI accelerates my learning, but the understanding is mine.

---

## What I've Built (Phase 1)

### Core Features
- **Workflow Registration**: Accept YAML or JSON workflow definitions with validation
- **Execution Engine**: Create and manage workflow executions with proper state transitions (PENDING → RUNNING → SUCCESS/FAILED)
- **Task Distribution**: Publish tasks to RabbitMQ with guaranteed delivery
- **Worker Processing**: Separate worker service that consumes tasks and executes them (sleep, HTTP calls)
- **Callback System**: Workers report completion/failure back to orchestrator, triggering next task
- **State Persistence**: PostgreSQL stores all workflow definitions, executions, and task states with timestamps

### Architecture Decisions

**Why RabbitMQ over Kafka?**  
I chose RabbitMQ because this phase focuses on job queue semantics—prefetch limits, ack/nack, and worker fairness. Kafka is overkill for task orchestration and adds operational complexity. If Phase 3 requires event streaming or replay, I'll evaluate Kafka then.

**Why Transactions in Execution Creation?**  
Early on, I hit a race condition where a task was published before its database row existed, causing worker callbacks to fail with "task not found." I solved this by wrapping task creation in a transaction—commit first, *then* mark RUNNING and publish. This guarantees the orchestrator and worker see consistent state.

**Why Not Use an ORM?**  
I chose sqlc (generates type-safe Go from SQL) over an ORM because orchestration systems need precise control over transactions and locking. ORMs hide too much. With sqlc, I write explicit SQL and get compile-time safety, which caught several UUID marshalling bugs during development.

---

## Technical Challenges & How I Solved Them

### 1. **The NULL UUID Mystery**
**Problem:** API returned `{"error": "null value in column \"id\" violates not-null constraint"}` when creating workflows.

**Investigation:** I instrumented the handler, confirmed UUID generation worked, then inspected the sqlc-generated code. Discovered that `pgtype.UUID` requires `.Valid = true` to be set explicitly—`Scan()` alone wasn't enough.

**Solution:** Wrote a helper `toPgUUID()` that copies the 16-byte array and marks it valid. This pattern now applies to all UUID conversions.

**How AI Helped:** Claude pointed me to the pgtype documentation when I was stuck, but I spent an hour reading the pgx source code to understand *why* this pattern exists. Now I know how PostgreSQL's wire protocol handles NULL values, which helped me debug a similar issue with JSONB fields later.

**Why This Matters:** Shows I can debug through layers (HTTP → handler → persistence → Postgres protocol) and don't just throw print statements everywhere.

---

### 2. **Worker Running Orchestrator Binary**
**Problem:** Worker logs showed "orchestrator listening on :8080" instead of consuming tasks. Queue had 0 messages, but executions stayed RUNNING forever.

**Root Cause:** Dockerfile's `ENTRYPOINT` was `/usr/local/bin/orchestrator`. In docker-compose.yml, I only set `command: ["/usr/local/bin/worker"]`, which Docker interpreted as *arguments* to the entrypoint, not a replacement.

**Solution:** Changed `command` to `entrypoint` in the worker service. Added retry logic (like orchestrator) so worker survives RabbitMQ startup delays.

**Trial and Error Journey:** I initially tried rebuilding the image, checking PATH variables, and even suspecting a Makefile bug. Claude suggested checking the Docker Compose documentation on entrypoint vs command. That led me to understand the difference between `ENTRYPOINT` and `CMD` in Dockerfiles—a fundamental concept I had glossed over before.

**Alternative Considered:** Multi-stage Dockerfile with separate images for orchestrator/worker. Rejected because it doubles build time and this project uses a monorepo pattern. Revisiting in Phase 2 if deployment complexity increases.

---

### 3. **Tasks Stuck in RUNNING State**
**Problem:** Execution stayed RUNNING, but queue was empty. Worker consumed messages but never updated the database.

**Debugging Process:**
1. Checked RabbitMQ metrics: `messages_ready=0`, meaning worker *did* consume.
2. Added logging to worker callback: discovered `callback()` returned errors but was ignored (`_ = callback(...)`).
3. Realized worker ack'd messages *before* confirming orchestrator received the callback.

**Solution:** 
- Check callback HTTP status; if ≥ 400, treat as error.
- If callback fails, `Nack(requeue=true)` so RabbitMQ retries.
- Only `Ack()` after successful callback.

**What I Learned:** This bug taught me about distributed systems guarantees the hard way. I spent hours reading RabbitMQ documentation and discussing with Claude about at-least-once vs at-most-once delivery. Now I understand why services like Temporal exist and what problems they're solving.

**Trade-off:** This introduces at-least-once delivery (task might execute twice if callback fails after task completes). For Phase 1, I documented this as acceptable since tasks are idempotent (sleep, GET requests). Phase 2 will add idempotency keys.

---

### 4. **Docker Networking in Codespaces**
**Problem:** `curl localhost:8080` from host failed with "connection refused" even though container was running.

**Why:** Codespaces doesn't support Docker's userland proxy (`docker-proxy`), so `ports: ["8080:8080"]` in docker-compose.yml fails silently.

**Solutions Tried:**
1. ❌ Run orchestrator on host → failed because `postgres` hostname doesn't resolve (Compose DNS only works inside the network).
2. ✅ Added `ports: ["8080:8080"]` *and* fixed orchestrator's RabbitMQ retry logic so it survives slow broker startup.

**Key Learning:** Always check `docker compose ps` and `docker compose logs` *together*. A service showing "Up" doesn't mean it's healthy—orchestrator was crashing in a restart loop until I added retry backoff.

---

## Skills Demonstrated

### Problem-Solving Methodology
- **Layered Debugging:** When a bug spans multiple services (HTTP → DB → Queue → Worker), I isolate each layer systematically.
- **Hypothesis Testing:** For the NULL UUID issue, I tested three hypotheses (wrong UUID generation, wrong SQL query, wrong type conversion) before finding the root cause.
- **Metrics-Driven:** Used `rabbitmqctl list_queues` and `psql` queries to confirm system state before making code changes.

### Production-Level Thinking
- **Transactional Consistency:** Ensured task rows exist before publishing to queue.
- **Error Handling:** Worker retries callbacks with backoff; orchestrator retries RabbitMQ connection.
- **Observability:** Every state transition logs timestamps, attempts, and error messages for forensic debugging.
- **Idempotency Awareness:** Callback handlers return 200 for already-completed tasks to support at-least-once delivery.

### System Design Trade-offs
- Chose simplicity (RabbitMQ, direct callbacks) over complexity (Kafka, separate event bus) because Phase 1 requirements don't justify the operational overhead.
- Picked sqlc over ORM for transparency and safety in a concurrency-sensitive system.
- Accepted at-least-once delivery risk in Phase 1 with a plan to mitigate in Phase 2.

### Learning with AI, Building with Intent
I use AI agents as **force multipliers**, not crutches:
- **When I'm stuck:** Claude helps me find relevant documentation or suggests debugging approaches I haven't considered.
- **When I'm learning:** I ask Claude to explain trade-offs (e.g., "Why would I use context.WithTimeout vs time.After?") and then implement both to see the difference.
- **When I'm designing:** I prototype with AI assistance but always ask: "What would a senior engineer criticize about this approach?" Then I refactor.

**Every feature in this project went through multiple iterations.** The callback system alone had three rewrites as I learned about idempotency, retry semantics, and HTTP status code handling. AI helped me move faster, but the learning—and the mistakes—are mine.

---

## Technologies & Tools Mastered

**Languages & Frameworks:**
- Go (chi router, pgx database driver, AMQP client)
- SQL (PostgreSQL with transactional DDL, indexes, constraints)

**Infrastructure:**
- Docker Compose (multi-service orchestration, healthchecks, dependency management)
- RabbitMQ (queue semantics, prefetch, ack/nack, durability)
- PostgreSQL (JSONB storage, UUID types, timestamptz)

**Development Tools:**
- sqlc (type-safe query generation)
- Make (build automation, migration targets)
- Docker (multi-stage builds, Alpine-based images)

**Debugging & Observability:**
- `docker compose logs`, `rabbitmqctl`, `psql` for live system inspection
- HTTP traffic analysis (curl, request/response inspection)
- Systematic hypothesis-driven debugging

---

## Phase 1 Acceptance Criteria ✅

- [x] Register workflow (YAML/JSON) with validation → responds 201 with workflow ID
- [x] Trigger execution → creates DB rows, publishes first task to queue
- [x] Worker consumes task → executes (sleep/HTTP), callbacks orchestrator
- [x] Orchestrator updates status → advances to next task or marks execution SUCCESS
- [x] Failed tasks → callback `/fail`, execution marked FAILED, error stored
- [x] GET `/executions/{id}` → returns full execution + tasks with timestamps
- [x] Idempotent callbacks → repeated requests return 200 without side effects
- [x] End-to-end test → workflow with 3 tasks completes successfully

---

## What's Next (Phase 2 & Beyond)

**Phase 2: Reliability & Resilience**
- Retry policies per task (exponential backoff, max attempts)
- Idempotency keys to support exactly-once semantics
- Dead-letter queue for failed tasks
- Task timeout enforcement

**Phase 3: Advanced Orchestration**
- Parallel task execution (DAG-based dependencies)
- Conditional branching (if/else in workflows)
- Dynamic task generation (loops, fan-out)

**Phase 4: Observability**
- Prometheus metrics (task duration, queue depth, error rates)
- Distributed tracing (OpenTelemetry)
- Web UI for workflow monitoring

---

## How to Run This Locally

**Prerequisites:** Docker, Docker Compose, Go 1.23+
```bash
# Start infrastructure
make compose-up

# Run migrations
docker compose exec -T postgres psql -U edw -d edw -f - < migrations/0001_init.sql

# Register a workflow
curl -X POST -H "Content-Type: application/x-yaml" \
  --data-binary @sample_workflow.yaml \
  http://localhost:8080/workflows

# Trigger execution (use workflow_id from response)
curl -X POST -H "Content-Type: application/json" \
  -d '{"workflow_id":"<uuid>"}' \
  http://localhost:8080/executions

# Check status (use execution_id from response)
curl http://localhost:8080/executions/<uuid>
```

**Logs & Debugging:**
```bash
docker compose logs -f orchestrator  # API + task progression
docker compose logs -f worker        # Task execution + callbacks
docker compose exec postgres psql -U edw -d edw -c "SELECT * FROM execution_tasks;"
docker compose exec rabbitmq rabbitmqctl list_queues
```

---

## Why I'm a Strong Hire Despite Being Junior

**I Debug Like a Senior:**  
Most junior engineers panic when things break. I systematically isolate the problem (metrics, logs, DB state), form hypotheses, and test them. The NULL UUID and stuck RUNNING bugs took me hours, but I emerged understanding pgx internals and RabbitMQ ack semantics at a deep level.

**I Think About Production:**  
I didn't just build a happy-path prototype. I considered failure modes (callback failures, queue durability, transaction rollbacks) and made explicit trade-offs (at-least-once vs. exactly-once) with a plan to iterate.

**I Document Decisions:**  
Every architectural choice (RabbitMQ vs Kafka, sqlc vs ORM) has a written rationale. Future me (or teammates) won't wonder "why did we do it this way?"

**I Learn Fast:**  
Three weeks ago, I'd never used RabbitMQ or written a transactional workflow engine. Now I can explain prefetch semantics, transaction isolation, and callback idempotency patterns clearly.

**I Use AI Thoughtfully:**  
I don't treat AI as a magic box that writes code for me. I treat it as a senior engineer who's patient enough to answer my questions at 2 AM. When Claude suggests a solution, I ask "why?" and "what are the alternatives?" This project has hundreds of lines of code that went through multiple AI-assisted iterations, but I can walk through every decision and explain the trade-offs.

**I'm Not Done:**  
This is Phase 1 of a multi-phase project. I'm treating this like a real product, iterating based on what I learn. Phase 2 will address the exactly-once delivery gap and add retry policies. I'm building muscle memory for long-term system ownership.

---

## Contact

If you're looking for a junior engineer who approaches problems with curiosity and rigor, who knows how to leverage AI without losing agency, and who's hungry to work on distributed systems and infrastructure—let's talk.

**GitHub:** [github.com/vincentarck](https://github.com/vincentarck)  
**Project Repo:** [github.com/vincentarck/workflow-orchestrator](https://github.com/vincentarck/workflow-orchestrator)

---

*This project is built with care, debugged with patience, and documented for humans. If you made it this far, thanks for reading—I'd love to hear your feedback.*