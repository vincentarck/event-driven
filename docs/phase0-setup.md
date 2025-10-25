# Phase 0 — Prep Guide (Go + Postgres + RabbitMQ)

Audience: junior backend engineers spinning up the orchestration platform locally.

## Goal for Week 1
Set up a reliable local environment and repository skeleton so that Phase 1 (Core Engine & Worker) can start immediately.

| Deliverable | What "done" looks like |
| --- | --- |
| Tooling ready | `go`, `docker`, `docker compose`, `golangci-lint`, `sqlc`, `migrate` all return versions. |
| Repos prepared | `workflow-orchestrator` (main focus) exists on GitHub, with README stub and branch protections if required. |
| Go service skeleton | Module initialised, directories created, dependencies downloaded. |
| Local infra up | Postgres 15 + RabbitMQ 3.13 running via `docker compose`. |
| Database baseline | Migration `0001_init.sql` applied successfully. |
| sqlc configured | `sqlc generate` runs without errors. |
| Sample workflow | `sample_workflow.yaml` present for Phase 1 testing. |

---

## Step-by-step checklist
Follow these steps sequentially; each step includes verification commands.

### 1. Install core tooling

1. **Go 1.22+**
   ```bash
   wget https://go.dev/dl/go1.22.5.linux-amd64.tar.gz
   sudo rm -rf /usr/local/go
   sudo tar -C /usr/local -xzf go1.22.5.linux-amd64.tar.gz
   echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.bashrc
   source ~/.bashrc
   go version
   ```

2. **Docker & Docker Compose**
   ```bash
   sudo apt update
   sudo apt install -y ca-certificates curl gnupg
   sudo install -m 0755 -d /etc/apt/keyrings
   curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
   echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
   sudo apt update
   sudo apt install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
   sudo usermod -aG docker $(whoami)
   docker version
   docker compose version
   ```
   > Log out and back in if the `docker` command fails due to permissions.

3. **Make (optional but recommended)**
   ```bash
   sudo apt install -y make
   make --version
   ```

4. **golangci-lint**
   ```bash
   curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/master/install.sh | sh -s -- -b $(go env GOPATH)/bin v1.60.3
   golangci-lint version
   ```

5. **sqlc**
   ```bash
   go install github.com/sqlc-dev/sqlc/cmd/sqlc@latest
   sqlc version
   ```

6. **golang-migrate CLI**
   ```bash
   curl -L https://git.io/migrate-linux-amd64 -o migrate
   chmod +x migrate
   sudo mv migrate /usr/local/bin/
   migrate -version
   ```

> ✅ **Verification:** Ensure every command above returns a version string. If not, fix PATH or re-run the installer.

### 2. Prepare GitHub repositories

- Create two repositories (public or private as required):
  - `workflow-orchestrator`
  - `worker-templates`
- Locally, clone the orchestrator repo:
  ```bash
  git clone git@github.com:<username>/workflow-orchestrator.git
  cd workflow-orchestrator
  git status
  ```
- Optional: enable branch protections on `main` via GitHub settings.

### 3. Scaffold the Go module

1. Create the initial directory structure:
   ```bash
   mkdir -p cmd/orchestrator internal/{api,engine,persistence,queue,config} migrations sqlc pkg/types scripts
   ```

2. Initialise the Go module and fetch dependencies:
   ```bash
   go mod init github.com/<username>/workflow-orchestrator
   go get github.com/go-chi/chi/v5 \
          github.com/jackc/pgx/v5 \
          github.com/jackc/pgx/v5/pgxpool \
          github.com/joho/godotenv \
          github.com/rabbitmq/amqp091-go
   go mod tidy
   ```

3. Run `go list ./...` to confirm the module builds (it will succeed even without source files yet).

### 4. Stand up Postgres + RabbitMQ locally

1. Create `docker-compose.yml` in the repo root (Codespaces-friendly: no port publishing):
   ```yaml
   services:
     postgres:
       image: postgres:15
       container_name: edw_postgres
       environment:
         POSTGRES_USER: edw
         POSTGRES_PASSWORD: edwpass
         POSTGRES_DB: edw
       volumes:
         - pgdata:/var/lib/postgresql/data
       healthcheck:
         test: ["CMD-SHELL", "pg_isready -U edw -d edw"]
         interval: 5s
         timeout: 3s
         retries: 5

     rabbitmq:
       image: rabbitmq:3.13-management
       container_name: edw_rabbitmq
       environment:
         RABBITMQ_DEFAULT_USER: edw
         RABBITMQ_DEFAULT_PASS: edwpass
       healthcheck:
         test: ["CMD", "rabbitmq-diagnostics", "ping"]
         interval: 5s
         timeout: 3s
         retries: 5

   volumes:
     pgdata:
   ```

2. Launch the stack and verify health (Codespaces note: ports are not published to host):
   ```bash
   docker compose up -d
   docker compose ps
   ```

3. Validate connectivity from inside containers:
  ```bash
  docker compose exec postgres psql -U edw -d edw -c "SELECT 1;"
  docker compose exec rabbitmq rabbitmq-diagnostics ping
  ```
  - `SELECT 1` returns a single row with `1`.
  - RabbitMQ diagnostics ping should succeed.

### 5. Apply the initial database migration

1. Create `migrations/0001_init.sql` with the schema below:
   ```sql
   CREATE TABLE IF NOT EXISTS workflows (
     id UUID PRIMARY KEY,
     name TEXT NOT NULL,
     definition JSONB NOT NULL,
     created_at TIMESTAMPTZ NOT NULL DEFAULT now()
   );

   CREATE TABLE IF NOT EXISTS executions (
     id UUID PRIMARY KEY,
     workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
     status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCESS','FAILED')),
     created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
     started_at TIMESTAMPTZ,
     finished_at TIMESTAMPTZ
   );

   CREATE TABLE IF NOT EXISTS execution_tasks (
     id UUID PRIMARY KEY,
     execution_id UUID NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
     task_name TEXT NOT NULL,
     order_index INT NOT NULL,
     status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCESS','FAILED')),
     attempts INT NOT NULL DEFAULT 0,
     last_error TEXT,
     started_at TIMESTAMPTZ,
     finished_at TIMESTAMPTZ
   );

   CREATE INDEX IF NOT EXISTS idx_execution_tasks_exec ON execution_tasks(execution_id);
   ```

2. Run migrations (choose one):
   - Option A: using migrate container (requires correct volume/network)
     ```bash
     docker run --rm --network $(basename "$PWD")_default \
       -v "$PWD/migrations":/migrations \
       migrate/migrate -source file:///migrations \
       -database "postgres://edw:edwpass@postgres:5432/edw?sslmode=disable" up
     ```
   - Option B: simple fallback using psql (streams the SQL file into Postgres container)
     ```bash
     docker exec -i edw_postgres psql -U edw -d edw -f - < migrations/0001_init.sql
     ```

3. Confirm tables exist:
   ```bash
   psql postgresql://edw:edwpass@localhost:5432/edw -c "\dt"
   ```

### 6. Configure sqlc

1. Create `sqlc.yaml`:
   ```yaml
   version: "2"
   sql:
     - engine: "postgresql"
       schema: "migrations"
       queries: "sqlc/queries"
       codegen:
         - out: "internal/persistence"
           plugin: "pgx/v5"
           options:
             package: "persistence"
   ```

2. Add query files under `sqlc/queries/`, for example `workflow.sql`:
   ```sql
   -- name: InsertWorkflow :exec
   INSERT INTO workflows (id, name, definition)
   VALUES ($1, $2, $3);

   -- name: GetWorkflow :one
   SELECT * FROM workflows WHERE id = $1;
   ```
   > Add similar files for executions and execution_tasks.

3. Generate type-safe Go code:
   ```bash
   sqlc generate
   ```

4. Verify generated files appear under `internal/persistence/` and run `go test ./...` (it will report `?` packages until code exists, which is expected).

### 7. Draft a sample workflow definition

- Save the example below as `sample_workflow.yaml` in the repo root:
  ```yaml
  name: "http_and_sleep_demo"
  tasks:
    - name: "prepare"
      type: "sleep"
      params:
        duration_ms: 500
    - name: "call_api"
      type: "http"
      params:
        method: "GET"
        url: "https://httpbin.org/status/200"
    - name: "finalize"
      type: "sleep"
      params:
        duration_ms: 300
  ```

- Keep this file handy for manual testing in Phase 1.

### 8. Prepare environment configuration

1. Create `.env.example` at repo root (use service hostnames on the Compose network):
   ```env
  DB_DSN=postgres://edw:edwpass@postgres:5432/edw?sslmode=disable
  RABBITMQ_URL=amqp://edw:edwpass@rabbitmq:5672/
   HTTP_ADDR=:8080
   ```

2. Use `github.com/joho/godotenv` in the orchestrator to load `.env` during development.

3. Add `.env` to `.gitignore` to avoid committing secrets:
   ```bash
   echo ".env" >> .gitignore
   ```

---

## Final verification before closing Phase 0

- `docker compose up -d` shows both services healthy.
- `migrate ... up` completes without errors.
- `sqlc generate` produces Go files.
- `go test ./...` passes (with placeholder packages).
- README (or doc folder) references these Phase 0 setup instructions.
- Push initial commit to `main` branch:
  ```bash
  git add .
  git commit -m "chore: bootstrap phase 0 environment"
  git push origin main
  ```

Once every item above is confirmed, Phase 0 is complete and Phase 1 tasks can begin with confidence.

## Learning reflection — Phase 0 (untuk junior engineer)

Apa yang kita pelajari dan istilah penting yang sempat bikin bingung, beserta solusinya:

- Docker userland proxy (jargon): proses kecil bernama `docker-proxy` yang dipakai Docker saat kamu "publish port" (ports:) dari container ke host. Di Codespaces, binary ini tidak tersedia, sehingga publish port gagal. Solusi: jangan publish port; jalankan semua layanan di jaringan Compose (bridge) dan akses menggunakan `docker compose exec` atau port forwarding Codespaces.

- Bridge network vs host network:
  - Bridge (default) memberi DNS internal antar service (hostname `postgres`, `rabbitmq`). Aman dan portable di Codespaces.
  - Host network mengikat ke network host langsung; tidak tersedia di semua environment (termasuk sebagian setup Codespaces), jadi kita hindari.

- Healthcheck: perintah untuk menilai apakah container "sehat". Contoh: `pg_isready` untuk Postgres dan `rabbitmq-diagnostics ping` untuk RabbitMQ. Kita pakai ini agar service dependent (seperti orchestrator) menunggu DB/queue siap.

- Service discovery di Compose: hostname service sama dengan nama servicenya. Dari kontainer lain, `postgres:5432` dan `rabbitmq:5672` otomatis resolv berkat DNS internal Docker.

- sqlc & PATH: setelah `go install`, binary berada di `$(go env GOPATH)/bin`. Pastikan PATH menambahkan direktori ini sebelum menjalankan `sqlc generate`.

- Migrate vs psql streaming: tool `migrate` nyaman tapi butuh parameter path yang tepat (source=file:///migrations). Jika gagal, kita gunakan fallback yang simpel: pipe file SQL langsung ke `psql` di dalam container Postgres.

- DSN (Database Source Name): string koneksi Postgres, format `postgres://user:pass@host:port/db?sslmode=disable`. Di Compose gunakan `host=postgres` (bukan localhost) agar koneksi dari container lain berhasil.

- RabbitMQ vs Kafka: untuk job queue dengan ack/retry sederhana dan worker fan-out, RabbitMQ lebih ringan dan cocok di fase awal. Kafka lebih kuat untuk streaming skala besar, tapi lebih kompleks untuk setup dan operasional; bisa dipertimbangkan di fase lanjut.

Checklist problem→fix yang kita lakukan:
- Error `docker-proxy` saat publish port → Hapus mapping `ports:` dan gunakan bridge network; verifikasi layanan via `docker compose exec`.
- `sqlc` tidak ditemukan → Selesaikan `go install` (jangan dibatalkan), lalu tambah `$(go env GOPATH)/bin` ke PATH.
- `migrate` error path → Gunakan opsi `-source file:///migrations` yang benar, atau fallback psql streaming.
- `go run` gagal resolv `postgres` dari devcontainer → Jalankan orchestrator di Compose agar berada di jaringan yang sama, atau atur koneksi lintas jaringan dengan port forwarding bila diperlukan.
