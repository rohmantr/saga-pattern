# Runbook: Pesan di DLQ

Berlaku untuk semua consumer durable (`transfer-saga-risk`, `transfer-saga-ledger`, `ledger-saga`, `risk-transfer-initiated`). Pesan masuk `payflow.dlq.<consumer>` setelah `MaxDeliver` terlampaui atau saat payload poison. Setiap pesan membawa header `X-DLQ-Consumer`, `X-DLQ-Original-Subject`, `X-DLQ-Reason`.

## 1. Lihat pesan

```bash
NATS_URL=nats://localhost:4222 go run ./tools/dlqctl list --consumer ledger-saga --limit 20
```

Metrik `payflow_dlq_messages_total{consumer="..."}` pada `/metrics` harus sama dengan jumlah pesan yang terlihat.

## 2. Periksa satu pesan

```bash
NATS_URL=nats://localhost:4222 go run ./tools/dlqctl inspect <event-id|sequence>
```

Periksa `reason` dan `event_type`. Poison karena payload rusak atau invarian yang dilanggar tidak akan berubah dengan replay; perbaiki penyebabnya lebih dulu.

## 3. Replay

```bash
NATS_URL=nats://localhost:4222 go run ./tools/dlqctl replay <event-id|sequence> --yes
```

Replay mem-publish ulang ke `X-DLQ-Original-Subject` dengan `event_id` asli sebagai `Nats-Msg-Id`. Consumer tetap idempoten: pesan yang sebelumnya gagal tidak tercatat di `processed_events`, sedangkan pesan yang sudah pernah commit akan dilewati.

## 4. Verifikasi

- Status transfer/akun berubah sesuai harapan (query DB atau `GET /v1/transfers/{id}`).
- `payflow_stale_event_total` tidak naik karena event yang sama.
- Pesan tidak muncul lagi di `dlqctl list` untuk consumer tersebut setelah diproses; stream DLQ menyimpan retensi 30 hari, jadi pembersihan otomatis mengikuti `MaxAge`.

## Jangan

- Jangan replay massal tanpa memeriksa alasan tiap pesan.
- Jangan mengubah payload sebelum replay; itu memutus `event_id` dan idempotensi.
- Jangan menghapus pesan DLQ secara manual tanpa mencatat insiden.
