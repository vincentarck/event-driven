# Phase 1 — Core Engine & Basic Worker (Go + Postgres + RabbitMQ)

Tujuan: dari repo skeleton menuju sistem orkestrasi sederhana yang bisa:
- Daftarkan workflow (definisi YAML/JSON disimpan sebagai JSONB)
- Trigger eksekusi workflow → membuat execution + tasks
- Publish task pertama ke queue `edw.tasks`
- Worker konsumsi task `sleep`/`http`, lalu callback ke orchestrator
- Orchestrator update status task, lanjutkan task berikutnya hingga selesai

## Konsep inti (theory & knowledge)

- Orchestrator vs Worker: Orchestrator mengatur status & urutan eksekusi; Worker menjalankan pekerjaan aktual (I/O, compute) dan melapor hasilnya.
- Queue semantics (RabbitMQ): pesan dikirim ke queue; worker consume satu-per-satu; gunakan ack untuk menandai selesai. Prefetch=1 mencegah satu worker mengambil terlalu banyak pesan.
- Idempotensi (singkat): endpoint callback sebaiknya aman dipanggil dua kali (mis. abaikan jika task sudah SUCCESS/FAILED). Fase 1 boleh minimal tanpa idempotensi penuh; tambahkan cek status sederhana.
- Transaksi & konsistensi: perubahan status sebaiknya dilakukan atomik per langkah (misal: mark task RUNNING lalu publish). Fase 1 boleh sederhana tanpa two-phase commit; cukup urutan yang rapi + handling error jelas.
- Status model: Execution: PENDING → RUNNING → SUCCESS/FAILED. Task: PENDING → RUNNING → SUCCESS/FAILED; `order_index` menentukan urutan.

## API minimal (Contract)

- POST /workflows
  - Content-Type: application/x-yaml atau application/json
  - Body (minimal): `{ name, tasks:[{name,type,params}] }`
  - Validasi: `tasks[].type ∈ {sleep,http}`; `sleep.params.duration_ms` int; `http.params.method,url` string
  - Response: `{ id, name }`

- POST /executions
  - Body: `{ workflow_id: "uuid" }`
  - Flow:
    1) Insert `executions` (PENDING)
    2) Insert `execution_tasks` untuk setiap task (PENDING)
    3) Set execution→RUNNING, task pertama→RUNNING
    4) Publish pesan ke `edw.tasks` berisi `{execution_id, task_id, task_name, task_type, params, callback_base_url}`
  - Response: `{ id }`

- GET /executions/:id
  - Return ringkasan eksekusi + daftar tasks terurut by `order_index`.

- POST /tasks/:id/complete | /tasks/:id/fail
  - Body success (opsional): `{ output?: any, metrics?: {duration_ms} }`
  - Body fail: `{ error: string }`
  - Effect: update status task; jika success dan ada next task → set next RUNNING + publish; jika terakhir → set execution SUCCESS; kalau fail → execution FAILED (fase 1).

## Data model (rekap)
- `workflows(id,name,definition JSONB,created_at)`
- `executions(id,workflow_id,status,created_at,started_at,finished_at)`
- `execution_tasks(id,execution_id,task_name,order_index,status,attempts,last_error,started_at,finished_at)`

## Payload queue `edw.tasks`
```json
{
  "execution_id": "uuid",
  "task_id": "uuid",
  "task_name": "prepare",
  "task_type": "sleep",
  "params": {"duration_ms": 500},
  "callback_base_url": "http://orchestrator:8080"
}
```
Catatan: `callback_base_url` menunjuk ke service orchestrator di jaringan Compose (hostname `orchestrator` kalau service ini diekspos antar container). Jika orchestrator belum berjalan sebagai service terpisah, bisa gunakan env `HTTP_ADDR` dan tentukan alamatnya.

## Langkah implementasi

1) HTTP server + routing
- Tambah dependency `github.com/go-chi/chi/v5`
- Router dasar + middleware recover/logger (opsional)
- Endpoint stub untuk 5 API di atas

2) Persistence wiring (sqlc)
- Gunakan kode di `internal/persistence` hasil generate sqlc
- Tambah fungsi service: `InsertWorkflow`, `CreateExecution (+ tasks)`, `GetExecutionWithTasks`, `UpdateTaskStatus`

3) POST /workflows
- Deteksi Content-Type (YAML vs JSON)
- Jika YAML → parse `yaml.v3`, konversi ke map → `json.Marshal` untuk disimpan sebagai JSONB
- Validasi field minimal; simpan ke DB (id uuid baru)

4) RabbitMQ client (publisher)
- Dependency: `github.com/rabbitmq/amqp091-go`
- Connect ke `RABBITMQ_URL`, declare queue `edw.tasks` (durable)
- `ch.Qos(1,0,false)` untuk prefetch=1
- Publish `deliveryMode Persistent (2)`

5) POST /executions
- Buat `executions` + `execution_tasks` (PENDING)
- Set execution RUNNING, task[0] RUNNING (set started_at)
- Publish pesan pertama ke `edw.tasks`

6) Callbacks
- `POST /tasks/:id/complete`: mark SUCCESS; jika ada next task → RUNNING + publish; jika tidak → execution SUCCESS
- `POST /tasks/:id/fail`: mark FAILED; execution FAILED

7) Worker (service terpisah)
- Connect ke RabbitMQ, declare queue `edw.tasks`
- Consume (prefetch 1)
- Untuk `sleep`: `time.Sleep(duration)`; untuk `http`: request sederhana (timeout 5s)
- Setelah selesai: POST callback ke orchestrator
- Ack message setelah callback sukses; jika callback gagal, boleh retry lokal 1–2x

## Menjalankan di Codespaces
- Jalankan Postgres + RabbitMQ:
  ```bash
  docker compose up -d
  docker compose ps
  ```
- Jalankan orchestrator sebagai service (opsi A):
  ```bash
  docker compose build orchestrator
  docker compose up -d orchestrator
  docker compose logs -f orchestrator
  ```
- Uji API dari dalam container (karena tidak publish port):
  ```bash
  docker compose exec orchestrator curl -s http://localhost:8080/healthz || true
  # Untuk register/trigger bisa gunakan curl di dalam container yang sama
  ```
- Alternatif: jalankan orchestrator via `go run` di devcontainer dengan DB_DSN mengarah ke `postgres` (perlu akses jaringan; paling mudah tetap pakai compose).

## Acceptance criteria
- Register workflow (YAML) → 201
- Trigger execution → publish task pertama ke `edw.tasks`
- Worker log menunjukkan eksekusi task
- GET /executions/:id → status berubah dari PENDING → RUNNING → SUCCESS (atau FAILED)

## Testing & refleksi
- Unit: parser YAML→JSON, validasi task types, repo insert/select (sqlc)
- Integration smoke: script register → trigger → poll GET sampai selesai
- Observasi yang penting:
  - Pastikan penamaan queue konsisten (`edw.tasks`)
  - Perhatikan urutan status (RUNNING sebelum publish) agar tidak ada race
  - Tangani error publish/HTTP callback dengan log jelas; retry akan dibahas di fase berikutnya

## Jargon ringkas yang sering muncul
- Prefetch: batas jumlah pesan yang diambil worker sebelum ack. Prefetch=1 → satu pesan sekaligus.
- Durable queue & persistent message: agar pesan tetap ada jika broker restart.
- Idempotent: aman jika operasi dipanggil ulang — penting untuk callback agar tidak double-apply.
- Dependency injection sederhana: pass `DB`, `Publisher` ke handler via struct `App{}`.
