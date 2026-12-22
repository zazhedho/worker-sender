# worker-sender — Desain

Tanggal: 2026-12-22
Status: draft, menunggu persetujuan owner

## Tujuan dan alasan

`service-sender` sekarang hanya publisher: ia menyimpan job di Postgres (`messages`), mem-publish
payload ke RabbitMQ, lalu menghapus payload dari DB. Belum ada yang benar-benar mengirim email.
`worker-sender` adalah consumer-nya: mengambil pesan dari antrian, mengirim lewat Brevo, dan
meng-update status job di DB yang sama sesuai kontrak `service-sender`.

Owner ingin setiap project mudah dirawat dan scalable, dan worker ini **menjadi contoh untuk worker
lain** nanti (WhatsApp, dan worker non-pengiriman). Karena itu struktur dan alurnya harus seragam
dengan `service-sender` / starter-kit, dan bagian yang generik (consume, retry, status) dipisah
jelas dari bagian yang khusus kanal (payload, provider).

## Sasaran

- Mengirim email `message.email.v1` lewat Brevo HTTP API dan menyimpan `provider_message_id`.
- Mengikuti kontrak `service-sender/docs/contracts/worker-db.md` dan `message.email.v1.md` persis.
- Retry dengan jeda untuk kegagalan sementara, dengan batas waktu per jenis email.
- Tidak pernah mengirim dua kali untuk job yang sudah `sent`/`failed`; tidak pernah kehilangan pesan
  diam-diam (yang tidak bisa diproses berakhir di DLQ atau `failed`, terlihat oleh operator).
- Menambah kanal baru = menambah satu modul; runtime tidak berubah.
- Bisa di-scale dengan menambah concurrency atau instance tanpa perubahan kode.

## Bukan sasaran

- Endpoint HTTP publik. Hanya `/healthz` dan `/readyz` untuk Docker.
- Modul WhatsApp (provider belum dipilih). Struktur disiapkan, modulnya tidak dibuat.
- Library worker bersama di `gokit`. Runtime ditulis supaya bisa diangkat nanti setelah ada worker
  kedua (pilihan owner: pendekatan A).
- Metrics/Prometheus, dashboard, alerting. Log terstruktur saja.
- Membaca event Brevo (delivered/bounce). Itu tetap di `service-sender` (`get_email_status`).
- Menjalankan migrasi. `service-sender` pemilik skema.

## Anti-sasaran (gagal walau "jalan")

- Email terkirim dua kali karena redelivery RabbitMQ.
- OTP terkirim setelah kodenya kedaluwarsa.
- Isi email, kode OTP, URL reset, atau API key muncul di log atau `last_error`.
- Pesan hilang tanpa jejak (di-ack padahal belum terkirim dan job tidak `failed`).
- Satu job bermasalah memblokir antrian.

## Batasan

- Go, versi dan library sama dengan `service-sender`: Gin (hanya untuk health), GORM/Postgres,
  `github.com/rabbitmq/amqp091-go`, `gokit`, `logus`.
- RabbitMQ 4.4 di `vps-worker` (quorum queue). User RabbitMQ: `app` (sudah ada).
- Postgres 19 di `vps-main` (`10.20.1.146:5432`), user/database `service_sender`, `sslmode=require`
  (sertifikat self-signed). Port 5432 sudah dibuka hanya untuk `vps-worker` (`10.20.1.156/32`).
- Topologi utama (`messages`, `messages.dlx`, `message.email`, `message.email.dlq`) dideklarasikan
  oleh `service-sender`. Antrian retry adalah urusan worker (spec `service-sender`).
- `vps-worker` belum punya Docker.

## Pendekatan yang dipertimbangkan

| | Pendekatan | Trade-off | Status |
|---|---|---|---|
| A | Repo sendiri, kerangka worker bergaya starter-kit, runtime generik di dalam repo | Seragam dengan `service-sender`, jadi contoh untuk worker lain; runtime terduplikasi saat ada worker kedua | **Dipilih owner** |
| B | Runtime worker sebagai library di `gokit` | Paling reusable, tapi abstraksi dibuat sebelum ada worker kedua sehingga kemungkinan salah bentuk | Ditunda: angkat dari A setelah ada worker kedua |
| C | Binary kedua di repo `service-sender` | Berbagi kode kontrak, tapi bertentangan dengan proyek dan VPS terpisah, deploy saling memicu | Ditolak |

## Arsitektur

### Alur satu pesan

```
RabbitMQ message.email ──► consumer (runtime) ──► decode envelope (job_id, channel, type, created_at)
                                                   │ gagal decode → reject tanpa requeue (DLQ)
                                                   ▼
                                     Claim di DB (UPDATE … status IN queued|published|retrying)
                                       │ 0 baris: sent/failed → ack (duplikat)
                                       │          lainnya/tidak ada → reject tanpa requeue (DLQ)
                                       ▼
                         modul kanal: Send(payload) ──► Brevo
                                       │
             ┌─────────────────────────┼───────────────────────────────┐
             ▼                         ▼                               ▼
        diterima                 gagal sementara                  gagal permanen
   UPDATE → sent              masih dalam batas waktu?          UPDATE → failed
   + provider_message_id      ya: UPDATE → retrying,            ack
   ack                        publish ke antrian retry
                              (confirm), lalu ack
                              tidak: UPDATE → failed, ack
```

Urutan penting:
- **Status DB ditulis sebelum ack.** Kalau proses mati setelah kirim tapi sebelum `sent`, RabbitMQ
  mengirim ulang, claim gagal karena status masih `processing`, dan pesan masuk DLQ (kontrak). Email
  tidak terkirim dua kali; job terlihat macet untuk operator.
- **Retry: `retrying` di DB → publish retry dengan publisher confirm → ack pesan asli.** Kalau publish
  retry gagal, publish dicoba ulang dengan jeda sampai berhasil. Hanya kalau batas waktu shutdown
  habis, pesan di-`Nack(requeue=true)`; karena header attempt tidak cocok lagi, pesan itu masuk DLQ
  dan job tetap `retrying` sampai operator mem-publish ulang (dicatat di README).
- **Pesan retry dipublish dengan header baru** (tidak menyalin header delivery, terutama `x-death`),
  `mandatory=true`, dan pesan yang dikembalikan broker (unroutable) dianggap gagal publish, sama
  seperti publisher `service-sender`. Header `x-sender-attempt` berisi nilai `attempts` saat retry
  dijadwalkan.
- Publish retry terus mencoba dengan jeda `BusyBackoff` sampai sukses atau shutdown; tidak ada budget
  retry saat broker down. Gangguan broker dapat meninggalkan salinan DLQ yang sudah usang; cek status
  `messages` sebelum tindakan operator.
- **Claim memeriksa `attempts`** (lebih ketat dari kontrak, tetap kompatibel): pesan tanpa header
  `x-sender-attempt` hanya boleh meng-claim `queued`/`published` dengan `attempts = 0`; pesan retry
  hanya boleh meng-claim `retrying` dengan `attempts = x-sender-attempt`. Duplikat pesan asli yang
  datang saat job sedang `retrying` gagal claim dan masuk DLQ, sehingga tidak ada dua rantai retry
  paralel. Kontrak `worker-db.md` di `service-sender` diperbarui untuk mencatat ini.
- Header `x-sender-attempt` yang ada tetapi bukan integer non-negatif yang valid masuk DLQ; header
  yang tidak ada tetap diperlakukan sebagai pesan awal.
- Kalau update DB setelah kirim gagal, lihat "Kegagalan infrastruktur".

### Klasifikasi hasil kirim (modul email)

| Hasil Brevo | Kelas |
|---|---|
| 2xx | diterima; `provider_message_id` disimpan `NULL` bila `messageId` hilang atau tidak dapat dibaca, dengan log peringatan |
| 429, 5xx, timeout, error jaringan | sementara |
| 401, 403 (API key salah/dicabut) | sementara, dicatat `last_error = "provider auth error (HTTP <code>)"`; log level error dengan status HTTP. Alasannya: salah konfigurasi tidak boleh membakar semua job menjadi `failed` dalam hitungan detik; batas waktu tetap berlaku |
| 400, 402, 404, 413, 422 dan 4xx lain | permanen |
| payload tidak lolos validasi skema v1 | permanen (job `failed`, `last_error = "invalid payload"`) |

Timeout dan 5xx bisa berarti Brevo sebenarnya sudah menerima email, dan Brevo tidak menjamin
dedup. **Keputusan owner: tetap kirim ulang untuk semua jenis.** Penerima sesekali bisa mendapat
email dobel saat Brevo bermasalah; itu diterima demi tidak kehilangan email. Duplikat karena
redelivery RabbitMQ tetap dicegah oleh claim.

`last_error` hanya berisi kelas + kode HTTP + pesan error Brevo yang sudah dipotong 300 karakter
dan dibersihkan dari alamat email penerima. Tidak pernah body request.

### Retry dan batas waktu

Batas waktu dihitung dari `created_at` di payload (waktu enqueue di `service-sender`):

| Jenis (`type`) | Batas waktu kirim |
|---|---|
| `otp`, `password_reset` | 10 menit |
| `campaign`, `info`, `notification` | 6 jam |

Jadwal jeda retry (berdasarkan `attempts` di DB setelah claim): 10 dtk, 30 dtk, 1 mnt, 2 mnt, 5 mnt,
15 mnt, 30 mnt, 1 jam, lalu 1 jam seterusnya. Sebelum menjadwalkan retry, worker memeriksa
`now + jeda <= created_at + batas`. Kalau tidak, job langsung `failed` dengan
`last_error = "delivery window exceeded"`. Pesan yang di-claim setelah batas lewat (misalnya
antrian menumpuk) juga langsung `failed` **tanpa dikirim**: OTP basi lebih buruk daripada tidak
terkirim.

Batas waktu dan jadwal adalah **kebijakan per modul** (modul email mendefinisikannya), bukan
konstanta runtime, supaya worker lain bisa punya kebijakan sendiri.

### Topologi retry RabbitMQ (dideklarasikan worker)

- Exchange `messages.retry` (direct, durable).
- Satu antrian per tingkat jeda per kanal, contoh `message.email.retry.10s`, `.30s`, `.1m`, `.2m`,
  `.5m`, `.15m`, `.30m`, `.1h`. Argumen: `x-queue-type=quorum`, `x-message-ttl=<jeda>`,
  `x-dead-letter-exchange=messages`, `x-dead-letter-routing-key=message.email.v1`,
  `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish`. Tidak ada consumer; pesan
  kembali ke `message.email` saat TTL habis.
- Binding: routing key = nama antrian.
- Satu antrian per jeda (bukan TTL per pesan) karena TTL per pesan menahan pesan di belakang pesan
  dengan TTL lebih panjang.
- `at-least-once` dead-lettering dipakai karena default quorum queue at-most-once bisa kehilangan
  pesan saat dead-lettering gagal.
- Antrian utama `message.email` hanya dicek dengan declare pasif. Worker tidak mendeklarasikan ulang
  argumennya (pemilik: `service-sender`). Kalau belum ada, worker menunggu dan mencoba lagi; `/readyz`
  gagal selama itu.
- Catatan `delivery-limit` quorum queue (default 20 di RabbitMQ 4.x): hanya `basic.reject`, putus
  koneksi, dan channel ditutup yang menambah hitungan; `basic.nack` dengan requeue **tidak**. Setiap
  jalur requeue diberi jeda supaya tidak ada loop panas. Saat DB gagal, handler yang gagal tidur lalu
  requeue; tidak ada pause consumer global. Pesan retry adalah pesan baru (hitungan mulai 0); rantai
  retry dibatasi oleh batas waktu, bukan `delivery-limit`.
- TTL antrian retry tidak bisa diubah tanpa nama antrian baru. Mengubah jadwal = menambah antrian
  dengan nama jeda baru.
- **Perubahan kecil di `service-sender` (sebelum deploy pertamanya):** antrian `message.email`
  dideklarasikan dengan `x-dead-letter-strategy=at-least-once` dan `x-overflow=reject-publish`,
  supaya reject ke DLQ tidak bisa kehilangan pesan. Antrian ini belum ada di production, jadi aman
  diubah sekarang; setelah ada, mengubah argumen memerlukan hapus-buat ulang antrian.
- Operator DLQ: pesan di DLQ bisa positif palsu (salinan kedua dari publish at-least-once saat job
  sedang `processing`, lalu job berakhir `sent`). Sebelum menindaklanjuti pesan DLQ, cek status job di
  DB. Ini dicatat di README worker.

### Concurrency dan scale

- Semua jenis email berbagi satu antrian `message.email`. **Keputusan owner:** volume campaign masih
  kecil, jadi tidak ada antrian prioritas. Risiko yang diterima: campaign besar di masa depan bisa
  menahan OTP sampai lewat batas 10 menit. Kalau volume campaign naik, tambahkan antrian/routing key
  prioritas di `service-sender` dan satu modul consumer lagi di worker (strukturnya sudah mendukung).

- `WORKER_CONCURRENCY` (default 4) goroutine memproses pesan; `prefetch = concurrency`.
- Scale horizontal: tambah instance; claim di DB dan `job_id` sebagai kunci idempoten membuat
  instance aman berjalan paralel.
- Dua koneksi AMQP per proses: consumer dan retry publisher. Flow control publisher tidak boleh
  menahan proses consume. Keduanya reconnect dengan backoff; topologi retry dideklarasikan ulang
  setiap reconnect.

### Kegagalan infrastruktur

- **DB tidak tersedia:** setiap handler yang gagal pada claim atau status tidur selama `BusyBackoff`
  (5 dtk), lalu `Nack(requeue=true)`. Consumer tidak dijeda secara global. Readiness gagal saat ping
  DB gagal.
- **DB gagal saat update setelah kirim diterima Brevo:** update `sent` dicoba ulang dengan backoff
  sampai 30 dtk total. Sebelum mencoba, worker selalu menulis log info `job_id` + `provider_message_id`
  (tanpa alamat atau isi), supaya operator bisa melengkapi baris secara manual. Kalau tetap gagal,
  pesan tidak di-ack (channel ditutup saat shutdown/reconnect); saat redelivery claim gagal (status
  `processing`) dan pesan masuk DLQ. Email tidak dobel; operator melihat job macet dan punya
  `provider_message_id` di log. Konsisten dengan kontrak.
- **RabbitMQ putus:** delivery yang belum di-ack dikembalikan RabbitMQ; worker reconnect.
- **Shutdown (SIGTERM):** berhenti consume, tunggu pesan yang sedang diproses selesai sampai
  `SHUTDOWN_TIMEOUT` (default 60 dtk, harus ≥ `BREVO_TIMEOUT` + 30 dtk retry DB + margin; divalidasi
  saat start), lalu tutup koneksi. `stop_grace_period` Docker 75 dtk.

### Struktur folder (seragam dengan service-sender/starter-kit)

```
cmd/worker/main.go                  entry point, flag --version
internal/app/                       wiring: config, DB, AMQP, health server, lifecycle, shutdown
internal/config/                    load + validate env (pola gokit, sama seperti service-sender)
internal/consumer/                  registry modul (analog internal/router)
  module/                           Deps, Module, Lifecycle (analog router/module)
  modules.go                        daftar modul aktif
  email/wire.go, register.go        modul email: rakit dependency + daftarkan handler ke antrian
internal/domain/message/            status, transisi, Outcome (Sent/Temporary/Permanent), envelope
internal/domain/email/              payload v1 + validasi + kebijakan retry email
internal/services/delivery/         pipeline netral kanal: claim → handler → terapkan kebijakan → status/retry/ack
internal/services/email/            Send(payload): panggil provider, klasifikasi hasil
internal/repositories/message/      SQL kontrak worker-db (claim, markSent, markRetrying, markFailed, status)
internal/handlers/queue/email/      decode pesan AMQP → panggil service email (analog handlers/http)
internal/infrastructure/rabbitmq/   koneksi, consumer runtime, publisher retry ber-confirm, topologi retry
internal/infrastructure/brevo/      client Brevo /v3/smtp/email
internal/infrastructure/database/   koneksi Postgres (sama seperti service-sender)
internal/architecture/              guard test struktur folder dan arah import (pola starter-kit)
internal/testutil/                  pgtest, amqptest
docs/contracts/                     salinan kontrak dari service-sender + catatan sinkronisasi
docs/adding-a-worker-module.md      panduan menambah kanal/worker baru
```

Kontrak modul (bentuk, bukan kode final):

```go
type Module interface {
    Name() string                     // "email"
    Queue() string                    // "message.email"
    Channel() string                  // "email"
    Policy() delivery.Policy          // batas waktu per type + jadwal jeda
    Handle(ctx, raw []byte) message.Outcome  // decode, validasi, kirim, klasifikasi
}
```

Runtime (`services/delivery` + `infrastructure/rabbitmq`) mengerjakan semua yang generik: envelope,
claim, batas waktu, retry, update status, ack/nack. Modul hanya tahu payload dan provider-nya.

### Kontrak

- Payload: struct Go `PayloadV1` di `internal/domain/email` + salinan
  `message.email.v1.schema.json`. Test memvalidasi contoh payload dari dokumen kontrak terhadap struct
  dan skema. Salinan diberi header "sumber: service-sender/docs/contracts, sinkronkan saat berubah".
- DB: hanya kolom dan transisi di `worker-db.md`. Semua `UPDATE` memakai `WHERE id AND channel AND
  status` dan `RETURNING`.

### Konfigurasi (env)

`APP_ENV` (wajib, tanpa default), `DATABASE_URL` atau `DB_HOST/DB_PORT/DB_USERNAME/DB_PASS/DB_NAME/DB_SSLMODE`,
`RABBITMQ_URL`, `BREVO_API_KEY`, `BREVO_TIMEOUT` (default 15 dtk), `WORKER_CONCURRENCY`,
`SHUTDOWN_TIMEOUT`, `HEALTH_ADDR` (default `0.0.0.0:8080` di container, port tidak dipublish ke
host). Validasi saat start sama gayanya dengan `service-sender` (secret tidak dicetak).

### Health

- `/healthz`: proses hidup.
- `/readyz`: DB ping OK, koneksi AMQP terbuka, consumer aktif.
- Docker `HEALTHCHECK` memakai `/readyz`.

### Deploy

- Repo GitHub baru `zazhedho/worker-sender` (private), image `ghcr.io/zazhedho/worker-sender`.
- Workflow `build.yml` dan `deploy.yml` meniru `service-sender` (build multi-arch arm64 di push ke
  `main`, deploy lewat SSH ke `vps-worker` setelah build sukses, environment `Production`).
- `vps-worker` adalah OCI A1 (**arm64**). Workflow tetap build `linux/amd64,linux/arm64` seperti
  `service-sender`, deploy hanya ke target `vps-worker`.
- Pemasangan Docker dan aturan `ufw` di `vps-worker` dikerjakan terpisah lewat SSH setelah owner
  menyetujui (bukan tugas builder kode). Login GHCR di server meniru cara `deploy.yml`
  `service-sender`. Direktori di server meniru `service-sender` (lihat `deploy.yml`-nya).
- User RabbitMQ `app` sudah punya izin `.* .* .*` di vhost `/`, cukup untuk mendeklarasikan
  `messages.retry` dan antrian retry (dicek 2026-12-21).
- Jaringan container:
  - Postgres: `DB_HOST=10.20.1.146` (lalu lintas keluar ter-NAT dengan IP `vps-worker`, sudah
    diizinkan).
  - RabbitMQ di host yang sama: `host.docker.internal` (`extra_hosts: host-gateway`) + aturan `ufw`
    untuk subnet jaringan compose ke port 5672, pola sama seperti `vps-main`.
- `stop_grace_period: 75s`.

### Pengujian

- Unit: klasifikasi hasil Brevo, kebijakan batas waktu dan jadwal jeda, validasi payload, pemotongan
  dan pembersihan `last_error`, pipeline delivery dengan fake repo/publisher/modul.
- Integrasi (Docker, dilewati tanpa env): repository terhadap Postgres dengan migrasi
  `service-sender` (diambil dari salinan SQL atau dijalankan dari modul git — keputusan builder,
  lihat bawah), dan alur penuh terhadap RabbitMQ nyata: retry kembali ke antrian setelah TTL,
  duplikat di-ack, job `processing` masuk DLQ, shutdown tidak kehilangan pesan.
- Client Brevo diuji dengan `httptest`; tidak ada panggilan Brevo sungguhan di test.

## Yang diputuskan owner

- Pendekatan A.
- Batas waktu: OTP/reset 10 menit, lainnya 6 jam.
- Worker menulis langsung ke DB yang sama, user `service_sender` dipakai bersama.
- RabbitMQ user `app`.
- Provider Brevo (dari sistem lama).
- Timeout/5xx Brevo dikirim ulang untuk semua jenis (duplikat sesekali diterima).
- Satu antrian untuk semua jenis email; antrian prioritas ditunda sampai volume campaign naik.

## Keputusan saya (bisa dikoreksi)

- Brevo HTTP API, bukan SMTP (mengembalikan `messageId`, mendukung lampiran).
- 401/403 dianggap sementara (lihat tabel).
- Jadwal jeda retry di atas.
- Deploy Docker + GHCR, meniru `service-sender`.
- Struktur folder di atas, `internal/consumer` sebagai analog `internal/router`.
- Claim memeriksa `attempts` lewat header `x-sender-attempt` (mencegah rantai retry paralel).
- Pesan retry dipublish dengan header baru, `mandatory=true`, dan confirm.
- Semua jalur requeue memakai `Nack` + jeda + jeda consumer, bukan loop cepat.
- Retry update `sent` 30 dtk + log `provider_message_id`; `SHUTDOWN_TIMEOUT` 60 dtk.
- Antrian retry kustom berbasis TTL, bukan fitur delayed retry bawaan RabbitMQ 4.3+ (yang jedanya
  linear dan diatur lewat policy), karena butuh jadwal jeda bertingkat per modul.
- Ubah deklarasi `message.email` di `service-sender` ke dead-lettering at-least-once sebelum deploy
  pertamanya.

## Diserahkan ke builder

- Nama file dan fungsi di dalam struktur di atas.
- Cara mendapatkan skema DB untuk test integrasi.
- Detail backoff reconnect dan log.
