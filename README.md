# Phase 1 Build Log

## Kondisi Terkini
- API `POST /workflows` sudah validasi & normalisasi YAML/JSON lalu simpan ke tabel `workflows`.
- Eksekusi workflow (`POST /executions`) kini transactional: insert PENDING, commit, set RUNNING, publish task pertama ke RabbitMQ.
- Callback `POST /tasks/:id/complete|fail` sudah update status task & execution, lanjutkan task berikutnya bila ada.
- `GET /executions/:id` mengembalikan ringkasan eksekusi dengan UUID & timestamp yang ramah klien.

## Jejak Implementasi (ketik ulang untuk latihan)
- `sqlc/queries/executions.sql` – tambah `UpdateExecutionStatus`; jalankan `make sqlc-generate` agar struct Go ikut terbarui.
- `sqlc/queries/execution_tasks.sql` – tambah `GetTask`, `GetNextTask`, perbarui kode ter-generate untuk akses task.
- `internal/api/handlers.go` – implementasi penuh lifecycle task (tx creation, publish, callback). Fokus pada blok `postExecutions`, `postTaskComplete`, `postTaskFail`.
- `cmd/orchestrator/main.go` – injeksi `DB *pgxpool.Pool` ke `api.App` demi transaksi di handler.

## Langkah Verifikasi
- `go install github.com/sqlc-dev/sqlc/cmd/sqlc@v1.30.0`
- `make sqlc-generate`
- `go test ./...`

## Catatan Penting
- Status execution berubah ke `RUNNING` sebelum publish untuk mencegah race saat worker callback.
- Callback sukses akan mencari task berikut via `order_index`; definisi diambil ulang dari `workflows.definition`.
- Callback gagal menandai execution `FAILED` dan menyimpan pesan error di kolom `last_error`.
- Semua timestamp dicatat dalam UTC memakai helper `timestamptzFromTime` agar seragam di Postgres.
