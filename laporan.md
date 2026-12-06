# Laporan Proyek Akhir Pengolahan dan Integrasi Data (PID)

**Kelompok:** PID-C-04  
**Topik:** Topik 1 — Smart Building Energy (Varian B: Rumah Sakit / *Hospital Cold-Chain & Critical Room Telemetry*)  
**Repositori GitHub:** [https://github.com/SheindyAfriliaManurung/Projek-Akhir-PID](https://github.com/SheindyAfriliaManurung/Projek-Akhir-PID)

---

## 1. Anggota Kelompok dan Pembagian Peran

Proyek dikerjakan oleh tiga anggota dengan pembagian tanggung jawab yang dilacak melalui GitHub Issues (`#1`–`#10`) dan riwayat commit/Pull Request (`#11`–`#17`):

| Peran | Anggota (Akun GitHub) | NIM | Komponen & Tanggung Jawab Utama | Issue Terkait |
|---|---|---|---|---|
| **Anggota 1 — Ingestion & Real-Time Streaming** | Ihwan Ridwan S Maulidian (`ihwanridwanAJH`) | `[Isi NIM Anggota 1]` | Simulator Python 20 perangkat rumah sakit (`src/simulator.py`), injeksi data kotor terkontrol, MQTT-to-Kafka bridge (`src/bridge.py`), Spark Structured Streaming agregasi *windowed* 1 & 15 menit (`src/streaming.py`), serta detektor *cold-chain excursion* & KPI alert (`src/excursions.py`) | `#2`, `#4`, `#5` |
| **Anggota 2 — Storage, Data Warehouse & Batch ETL** | Sheindy Afrilia Manurung (`SheindyAfriliaManurung`) | `[Isi NIM Anggota 2]` | Master data MySQL (`mysql/init/001_master.sql`), penyimpan raw MongoDB (`src/mongodb_sink.py`), generator backfill 7 hari (`src/backfill.py`), desain DDL star schema PostgreSQL (`sql/postgres_init.sql`, `sql/queries/cold_chain_violations.sql`), Airflow DAG (`airflow/dags/hospital_cold_chain_etl.py`), serta ETL Pandas & data quality (`src/etl.py`, `src/data_quality.py`, `src/cold_chain_metrics.py`) | `#3`, `#6`, `#7` |
| **Anggota 3 — Infrastructure, Dashboard & Integration** | Rama Pratama (`ramapratama12`) | `[Isi NIM Anggota 3]` | Orkestrasi Docker Compose dengan 13 entri service (`docker-compose.yml`, `.env.example`, `docker/`) terdiri atas 12 layanan runtime dan 1 layanan inisialisasi Kafka (`kafka-init`), sink Kafka-to-PostgreSQL real-time (`src/realtime_sink.py`), provisioning & dashboard Grafana real-time dan historis (`grafana/`), validasi *end-to-end*, skrip uji alert (`scripts/alert_probe.py`), dan dokumentasi (`README.md`, `docs/hasil-validasi.md`) | `#1`, `#8`, `#9` |

---

## 2. Ringkasan Sistem dan Kriteria Domain (Varian 1B — Rumah Sakit)

Sistem ini merupakan *pipeline* data *end-to-end* untuk pemantauan telemetri rumah sakit secara *real-time* maupun historis yang berjalan sepenuhnya secara lokal menggunakan Docker Compose (`docker compose up -d --build`). Sesuai spesifikasi Topik 1 Varian B:

- **Skala perangkat:** 20 perangkat simulasi (8 sensor ruang kritis ICU/OK, 8 sensor lemari pendingin obat/vaksin, dan 4 perangkat UPS/panel listrik) dengan laju pengiriman ~1 pesan/detik per perangkat.
- **Data kotor terkontrol:** Simulator (`src/simulator.py`) dan generator backfill (`src/backfill.py`) menyisipkan 3 jenis data kotor dengan persentase yang dapat dikonfigurasi (default `0.01` atau 1%): nilai suhu hilang (`null_temp_c`), nilai mustahil di luar rentang fisik (`implausible_temp_c` = `-40.0 °C`), dan pesan duplikat (`duplicate_delivery`).
- **Tantangan signature (*Cold-Chain Compliance*):** Memantau suhu lemari pendingin agar tetap dalam rentang patuh **2–8 °C** (inklusif), mendeteksi *excursion* untuk pembacaan yang secara fisik plausibel (`-20` s.d. `20 °C`), mengeluarkan alert bertingkat (**Warning** > 5 menit, **Critical** > 30 menit, dan **Recovery** saat kembali ke 2–8 °C), serta menghitung laporan kepatuhan harian per lemari tanpa menganggap jeda pengamatan > 5 menit (*observation gap*) sebagai waktu patuh.

---

## 3. Arsitektur Sistem

Seluruh komponen terhubung di jaringan internal Docker Compose tanpa layanan *cloud* berbayar:

```mermaid
flowchart LR
    SIM["Simulator Python<br/>(20 perangkat, ~1 msg/s)<br/>src/simulator.py"] -->|MQTT QoS 1<br/>hospital/#| MQTT["Eclipse Mosquitto<br/>(:1883)"]
    PROBE["Alert Probe<br/>scripts/alert_probe.py"] -.->|Uji Excursion 9.5 C| MQTT
    MQTT -->|Subscribe hospital/#| BRIDGE["MQTT-to-Kafka Bridge<br/>src/bridge.py"]
    BRIDGE -->|Produce JSON| KAFKA["Apache Kafka<br/>(KRaft :9092)<br/>4 Topik"]

    KAFKA -->|hospital.readings| SPARK["Spark Structured Streaming<br/>src/streaming.py + src/excursions.py"]
    SPARK -->|hospital.aggregates<br/>1m & 15m window| KAFKA
    SPARK -->|hospital.alerts<br/>Warning / Critical / Recovery| KAFKA
    SPARK -->|hospital.alert_device_kpi| KAFKA

    KAFKA -->|hospital.readings &<br/>hospital.alerts| MONGOSINK["MongoDB Sink<br/>src/mongodb_sink.py"]
    MONGOSINK -->|Insert raw_deliveries &<br/>raw_alerts| MONGO[("MongoDB<br/>hospital_raw")]
    BACKFILL["Backfill 7 Hari<br/>src/backfill.py"] -->|Deterministic<br/>1-min history| MONGO

    KAFKA -->|hospital.readings, alerts,<br/>aggregates| RTSINK["Realtime Sink<br/>src/realtime_sink.py"]
    RTSINK -->|Upsert realtime_latest,<br/>realtime_alert, realtime_aggregate| PG[("PostgreSQL<br/>warehouse")]

    MYSQL[("MySQL 8.4<br/>hospital_master")] -->|Master perangkat,<br/>lokasi & ambang batas| AIRFLOW["Airflow DAG (*/5 * * * *)<br/>hospital_cold_chain_etl<br/>Pandas ETL + Data Quality"]
    MONGO -->|Raw 7-hari terakhir| AIRFLOW
    AIRFLOW -->|Star Schema &<br/>Quality Report| PG

    PG -->|SQL Datasource| GRAFANA["Grafana 11.3.0 (:3000)<br/>Dashboard Real-Time & Historis"]
```

### Penjelasan Aliran Data
1. **Jalur Ingestion & Real-Time (*Hot Path*):** `simulator.py` memublikasikan JSON ke Mosquitto (`hospital/<device_type>/<location_id>`). `bridge.py` meneruskan payload tanpa mengubah isi pesan ke topik Kafka `hospital.readings` dengan `device_id` sebagai key dan `mqtt_topic` di header.
2. **Jalur Pemrosesan Streaming:** `streaming.py` membaca `hospital.readings`, melakukan deduplikasi berdasarkan `event_id` dalam *watermark* (15 menit untuk agregat, 30 menit untuk deteksi excursion), lalu:
   - Menghitung agregat per lokasi pada jendela **1 menit** dan **15 menit** ke `hospital.aggregates`.
   - Menjalankan `FridgeExcursionDetector` (`excursions.py`) per *micro-batch* 1 detik untuk menghasilkan event `warning`, `critical`, dan `recovery` ke `hospital.alerts`.
   - Menghitung jumlah perangkat unik yang sedang berstatus alert aktif via `AlertDeviceTracker` ke `hospital.alert_device_kpi`.
3. **Jalur Penyimpanan Mentah & Dashboard Real-Time:** `mongodb_sink.py` menyimpan seluruh *delivery* (termasuk duplikat berdasarkan `delivery_id`) ke koleksi `raw_deliveries` dan alert ke `raw_alerts`. Secara paralel, `realtime_sink.py` menyalin status terakhir perangkat, alert terbaru, dan agregat 1/15 menit ke tabel `realtime_latest`, `realtime_alert`, dan `realtime_aggregate` di PostgreSQL agar dapat ditampilkan Grafana setiap 5 detik.
4. **Jalur Batch ETL & Warehouse (*Cold Path*):** DAG Airflow `hospital_cold_chain_etl` berjalan setiap 5 menit mengeksekusi `src/etl.py`. ETL mengambil data master dan ambang batas dari MySQL (`hospital_master`), membaca jendela 7 hari terakhir dari MongoDB, melakukan pemeriksaan *data quality*, menghitung metrik kepatuhan harian berbasis durasi (`cold_chain_metrics.py`), dan memuat hasilnya ke star schema PostgreSQL (`warehouse`).

---

## 4. Daftar Perangkat dan Skema Pesan

### 4.1 Daftar 20 Perangkat Simulasi

Sesuai `mysql/init/001_master.sql` dan `src/simulator.py`:

| Tipe Perangkat (`device_type`) | Jumlah | ID Perangkat | Lokasi (`location_id`) | Tipe Lokasi | Rentang Normal & Batas Plausibel |
|---|---|---|---|---|---|
| `room` (Sensor Ruang Kritis) | 8 | `ROOM-001` s.d. `ROOM-004`<br>`ROOM-005` s.d. `ROOM-008` | `ICU-A` s.d. `ICU-D`<br>`OR-1` s.d. `OR-4` | `critical_care`<br>`operating_room` | Suhu 20–24 °C (plausibel 0–50 °C), kelembapan 40–60%, `positive_pressure: true` |
| `medicine_fridge` (Lemari Pendingin Obat/Vaksin) | 8 | `FRIDGE-001` s.d. `FRIDGE-004`<br>`FRIDGE-005` s.d. `FRIDGE-008` | `PHARMACY-F1` s.d. `PHARMACY-F4`<br>`VACCINE-F1` s.d. `VACCINE-F4` | `pharmacy`<br>`vaccine_storage` | Suhu patuh **2–8 °C** (plausibel **-20 s.d. 20 °C**), `door_open` (boolean, ~10% terbuka) |
| `ups` (UPS / Panel Listrik) | 4 | `UPS-001` s.d. `UPS-004` | `POWER-PANEL-1` s.d. `POWER-PANEL-4` | `electrical` | `load_pct` 10–79% (< 80%), `battery_pct` 50–100%, `on_battery` (~5% aktif) |

### 4.2 Skema Pesan JSON

1. **Reading Payload (`hospital/<device_type>/<location_id>` → Kafka `hospital.readings`):**
   Memenuhi seluruh field wajib (`device_id`, `device_type`, `location_id`, `timestamp`, `data`) ditambah identitas peristiwa logis (`event_id`), identitas transmisi (`delivery_id`), dan label audit injeksi (`fault_injected`):
   ```json
   {
     "device_id": "FRIDGE-001",
     "device_type": "medicine_fridge",
     "location_id": "PHARMACY-F1",
     "timestamp": "2026-12-06T05:16:22.400000+00:00",
     "event_id": "a1b2c3d4-...",
     "delivery_id": "e5f6a7b8-...",
     "data": { "temp_c": 4.82, "door_open": false },
     "fault_injected": []
   }
   ```
   > **Catatan duplikat:** Pengiriman duplikat mempertahankan `event_id` yang sama persis, tetapi memiliki `delivery_id` yang baru/berbeda sehingga tetap tercatat di `raw_deliveries` MongoDB namun dapat dideduplikasi di Spark dan Pandas ETL.

2. **Alert State Payload (Kafka `hospital.alerts`):**
   ```json
   {
     "device_id": "FRIDGE-001",
     "location_id": "PHARMACY-F1",
     "timestamp": "2026-12-06T05:21:23.700000+00:00",
     "event_id": "excursion-warning-uuid5",
     "active": true,
     "severity": "warning",
     "episode_id": "excursion-episode-uuid5",
     "episode_started_at": "2026-12-06T05:16:22.400000+00:00",
     "episode_duration_seconds": 300.039,
     "temperature_c": 9.5,
     "source_event_id": "reading-event-id"
   }
   ```
   Untuk event pemulihan, `severity` bernilai `"recovery"` dan `active` bernilai `false`.

3. **Windowed Aggregate Payload (Kafka `hospital.aggregates`):**
   Memuat `record_type: "window_aggregate"`, `window_minutes` (`1` atau `15`), `window_start`, `window_end`, `location_id`, `reading_count`, `room_temp_avg_c`, `fridge_temp_avg_c`, `ups_load_avg_pct`, `ups_battery_avg_pct`, dan `ups_on_battery_reading_count`.

4. **Alert Device KPI Payload (Kafka `hospital.alert_device_kpi`):**
   Memuat `record_type: "alert_device_kpi"`, `as_of`, `active_device_count`, dan `active_device_ids`.

---

## 5. Penyimpanan Master, Raw Storage, dan Star Schema Data Warehouse

### 5.1 Master Data (MySQL `hospital_master`) dan Raw Storage (MongoDB `hospital_raw`)
- **MySQL (`mysql/init/001_master.sql`):**
  - `location_master` (`location_id` PK, `location_type`, `active`)
  - `device_master` (`device_id` PK, `device_type`, `location_id` FK, `plausibility_min_temp_c`, `plausibility_max_temp_c`, `active`)
  - `operating_threshold` (`threshold_name` PK, `threshold_value`, `unit`) menyimpan `cold_chain_min_temp_c=2`, `cold_chain_max_temp_c=8`, `cold_chain_warning_minutes=5`, `cold_chain_critical_minutes=30`, `max_observation_gap_minutes=5`, dan `ups_max_load_pct=80`.
- **MongoDB (`src/mongodb_sink.py`):**
  - Koleksi `raw_deliveries`: indeks unik pada `delivery_id` dan indeks `(event_id, timestamp)`. Setiap *delivery* disimpan apa adanya (termasuk duplikat dan nilai null/ekstrem) untuk keperluan audit.
  - Koleksi `raw_alerts`: indeks unik pada `event_id` dan indeks `(device_id, timestamp)`.

### 5.2 Star Schema Data Warehouse (PostgreSQL `warehouse`)

Warehouse menggunakan **4 tabel dimensi** dan **4 tabel fakta** (melampaui syarat minimum 1 fakta dan 3 dimensi) pada `sql/postgres_init.sql`:

```mermaid
erDiagram
    dim_location ||--o{ dim_device : "lokasi perangkat"
    dim_location ||--o{ fact_reading_hourly : "location_id"
    dim_device ||--o{ fact_reading_hourly : "device_id"
    dim_time ||--o{ fact_reading_hourly : "time_key"

    dim_location ||--o{ fact_alert : "location_id"
    dim_device ||--o{ fact_alert : "device_id"
    dim_time ||--o{ fact_alert : "time_key"
    dim_alert_type ||--o{ fact_alert : "alert_type"

    dim_location ||--o{ fact_cold_chain_daily : "location_id"
    dim_device ||--o{ fact_cold_chain_daily : "device_id"

    dim_location {
        varchar location_id PK
        varchar location_type
    }
    dim_device {
        varchar device_id PK
        varchar device_type
        varchar location_id FK
    }
    dim_time {
        bigint time_key PK
        date full_date
        int year
        int month
        int day
        int hour
        int day_of_week
        boolean is_weekend
    }
    dim_alert_type {
        varchar alert_type PK
        text description
    }
    fact_reading_hourly {
        varchar device_id PK,FK
        timestamptz hour_start PK
        varchar location_id FK
        bigint time_key FK
        int reading_count
        double avg_temp_c
        double min_temp_c
        double max_temp_c
        double avg_humidity_pct
        double avg_load_pct
        double avg_battery_pct
        int ups_on_battery_reading_count
    }
    fact_alert {
        varchar alert_event_id PK
        varchar episode_id
        varchar device_id FK
        varchar location_id FK
        bigint time_key FK
        varchar alert_type FK
        varchar severity
        boolean active
        timestamptz started_at
        timestamptz event_time
        double duration_seconds
        double temperature_c
        varchar source_event_id
    }
    fact_cold_chain_daily {
        varchar device_id PK,FK
        date report_date PK
        varchar location_id FK
        int reading_count
        bigint observed_seconds
        bigint compliant_seconds
        double compliance_pct
        int excursion_count
        int estimated_excursion_minutes
    }
    fact_quality_report {
        bigserial report_id PK
        varchar fault_type
        bigint injected_count
        bigint caught_count
        bigint total_raw_deliveries
        timestamptz reported_at
    }
```

Selain tabel star schema di atas, PostgreSQL juga menampung tiga tabel operasional berlatensi rendah yang dikelola oleh `src/realtime_sink.py` untuk panel live Grafana: `realtime_latest`, `realtime_alert`, dan `realtime_aggregate`.

Query analitik `sql/queries/cold_chain_violations.sql` menjawab pertanyaan bisnis 7 hari: lokasi mana, lemari mana, dan pada jam berapa pelanggaran (`warning` dan `critical`) paling sering terjadi dengan menghitung `COUNT(DISTINCT alert.episode_id)`.

---

## 6. Ringkasan Data Quality (Disisipkan vs. Tertangkap)

### 6.1 Jenis Data Kotor, Deteksi, dan Penanganan

| Jenis Data Kotor | Cara Penyisipan (Simulator / Backfill) | Mekanisme Deteksi | Penanganan di Pipeline |
|---|---|---|---|
| **Nilai hilang (`null_temp_c`)** | Mengatur `data.temp_c = None` pada sensor ruang & lemari pendingin (default 1%). | `src/data_quality.py` menandai issue `missing`; `src/etl.py` menghitung per `event_id`. Di streaming, `excursions.py` memeriksa tipe numerik & `math.isfinite`. | **Tidak diimputasi.** Pesan tidak dimasukkan ke agregat bersih (`fact_reading_hourly`) maupun perhitungan kepatuhan (`fact_cold_chain_daily`), namun tetap tersimpan di MongoDB `raw_deliveries`. |
| **Nilai di luar rentang fisik (`implausible_temp_c`)** | Mengatur `data.temp_c = -40.0` pada `medicine_fridge` (default 1%). | `src/data_quality.py` membandingkan terhadap batas plausibel per perangkat di MySQL (`-20` s.d. `20 °C` untuk lemari, `0` s.d. `50 °C` untuk ruang). | Tetap disimpan di `raw_deliveries` untuk audit. Diabaikan oleh `FridgeExcursionDetector` agar `-40 °C` tidak memicu false-positive alert, dan disaring oleh Pandas ETL dari fakta bersih. |
| **Pesan duplikat (`duplicate_delivery`)** | Menggandakan payload dengan `event_id` sama tetapi `delivery_id` berbeda (default 1%). | `src/etl.py` mengelompokkan berdasarkan `event_id`; grup dengan `len(deliveries) > 1` dihitung sebagai 1 event terduplikasi. | Semua *delivery* disimpan di MongoDB (`unique index` pada `delivery_id`). Di Spark Streaming dideduplikasi memakai `dropDuplicatesWithinWatermark(["event_id"])`; di ETL Pandas hanya 1 record per `event_id` yang diproses. |

### 6.2 Kuantifikasi Hasil Uji Validasi (Snapshot 2026-12-06)

Berdasarkan catatan validasi aktual di `docs/hasil-validasi.md`:

1. **Saat Backfill 7 Hari (`python -m src.backfill --days 7`):**
   - Total *deliveries* yang dibuat: **203.630** dokumen (durasi 41,8 detik).
   - Data kotor yang disisipkan generator backfill: `null_temp_c` = **1.597**, `implausible_temp_c` = **756**, `duplicate_delivery` = **2.030**.

2. **Satu Putaran Batch ETL Jendela 7 Hari (`report_id` 7–9 pada `2026-12-06 05:09:36 UTC`):**
   - Total `raw_deliveries` di jendela 7 hari yang diproses ETL (gabungan backfill 7 hari + data live simulator/probe): **216.152** dokumen (total isi MongoDB keseluruhan: **216.775**).
   - Ringkasan tabel `fact_quality_report`:

| Jenis Data Kotor (`fault_type`) | Disisipkan (`injected_count`) | Tertangkap (`caught_count`) | Rasio Deteksi |
|---|---|---|---|
| `null_temp_c` | **1.692** | **1.692** | **100,0%** |
| `implausible_temp_c` | **815** | **815** | **100,0%** |
| `duplicate_delivery` | **2.152** | **2.152** | **100,0%** |
| **Total insiden data kotor** | **4.659** | **4.659** | **100,0%** |

---

## 7. Hasil Tantangan Signature (Cold-Chain Compliance)

### 7.1 Logika Deteksi Streaming (`src/excursions.py`) dan Batch (`src/cold_chain_metrics.py`)
- **Rentang patuh:** `2.0 °C <= temp_c <= 8.0 °C` (inklusif).
- **Plausibilitas:** hanya pembacaan dengan `-20.0 °C <= temp_c <= 20.0 °C` yang dapat memulai, melanjutkan, atau menutup episode excursion.
- **Eskalasi bertingkat:** `Warning` (`active: true`) dipicu saat durasi teramati `> 300 detik` (5 menit), `Critical` (`active: true`) saat durasi teramati `> 1.800 detik` (30 menit), dan `Recovery` (`active: false`) saat suhu kembali ke 2–8 °C. Masing-masing level hanya dikirim satu kali per `episode_id`.
- **Aturan Observation Gap:** Jika jeda antar-pembacaan valid melebihi **5 menit** (`_MAX_OBSERVATION_GAP = 5 menit`), jeda tersebut **tidak** ditambahkan ke durasi excursion dan **tidak** dianggap sebagai waktu patuh/pemulihan. Pada evaluasi harian batch (`fact_cold_chain_daily`), `compliance_pct` dihitung sebagai `100 * compliant_seconds / observed_seconds` (berbasis zona waktu `Asia/Jakarta`).

### 7.2 Hasil Uji Alert & Observation-Gap (2026-12-06)

Karena simulator live menghasilkan suhu normal 2–8 °C, pengujian *end-to-end* dijalankan menggunakan `scripts/alert_probe.py` pada `FRIDGE-001` (`PHARMACY-F1`) dengan suhu uji **9,5 °C** setiap 5 detik:

1. **Uji Eskalasi Alert Lengkap & Pemulihan (`FRIDGE-001`):**
   - Episode dimulai: `05:16:22,4 UTC`.
   - **Warning** (ambang `05:21:22,4 UTC`): tercatat di sistem `05:21:23,7 UTC` (latensi **~1,3 detik**), durasi teramati **300,039 detik**.
   - **Critical** (ambang `05:46:22,4 UTC`): tercatat di sistem `05:46:27,6 UTC` (latensi **~5,2 detik**), durasi teramati **1.804,06 detik**.
   - **Recovery** (`5,0 °C`): tercatat `05:58:54,6 UTC` (latensi **~1,6 detik**), total durasi teramati **2.550,601 detik**, `active=false`.
   - Ketiga event (`warning`, `critical`, `recovery`) memiliki `episode_id` yang sama, dan seluruh alert muncul jauh di bawah batas kriteria 1 menit.

2. **Uji Observation-Gap (`FRIDGE-001`):**
   - Skenario: 3 menit suhu `9,5 °C` (`06:04:39`–`06:07:39 UTC`), jeda tanpa data **~6 menit**, dilanjutkan 3 menit `9,5 °C` (`06:13:40`–`06:16:40 UTC`), lalu pulih ke `5,0 °C`.
   - **Warning** tercatat `06:15:46,6 UTC` pada durasi teramati **300,034 detik** (meskipun waktu dinding berjalan ~12 menit), membuktikan jeda 6 menit tidak dihitung ke dalam durasi excursion.
   - **Recovery** tercatat `06:16:43,6 UTC` pada durasi **356,384 detik** dengan `episode_id` yang sama; tidak terjadi eskalasi `Critical`.

3. **Rekap Kepatuhan Harian & Dashboard Grafana:**
   - Pada tabel `fact_cold_chain_daily` tanggal `2026-12-06`, `FRIDGE-001` mencatat `observed_seconds = 46.170 detik`, `compliant_seconds = 43.263 detik`, `compliance_pct = 93,70%`, `excursion_count = 3`, dan estimasi durasi penyimpangan **48 menit**.
   - Pada tampilan 7 hari dashboard **Analisis Historis Cold-Chain** (`docs/screenshots/historis-dashboard.png`), `FRIDGE-001` (`PHARMACY-F1`) memiliki kepatuhan kumulatif **99,5%** (157 jam teramati, 3 excursion), sedangkan `FRIDGE-002` s.d. `FRIDGE-008` mencatat kepatuhan **100%** (156 jam teramati, 0 excursion).

---

## 8. Tiga Temuan Berbasis Data

1. **Latensi Alert Real-Time di Bawah 6 Detik dan Akurasi Isolasi *Observation Gap***
   Dari log uji *end-to-end* pada `FRIDGE-001`, eskalasi **Warning** terjadi dalam **~1,3 detik** setelah melewati ambang 5 menit, **Critical** dalam **~5,2 detik** setelah melewati 30 menit, dan **Recovery** dalam **~1,6 detik** setelah pembacaan normal diterima—memenuhi SLA maksimal 1 menit dengan margin sangat lebar. Selain itu, saat terjadi kekosongan data ~6 menit, waktu teramati tidak bertambah (tercatat 300,034 detik saat Warning meski waktu dinding ~12 menit), mencegah *false Critical alert* sekaligus menghindari klaim kepatuhan palsu pada periode tanpa observasi.

2. **Isolasi 4.659 Insiden Data Kotor (2,16% Raw Deliveries) Mencegah Distorsi Analitik & Alert Palsu**
   Dalam satu jendela ETL 7 hari terhadap **216.152** *raw deliveries*, pipeline mendeteksi **100%** data kotor yang disisipkan: **1.692** nilai null, **815** suhu mustahil (`-40 °C`), dan **2.152** pengiriman duplikat (~2,16% total pesan). Tanpa mekanisme penyaringan terhadap batas plausibilitas MySQL (`-20` s.d. `20 °C`) dan deduplikasi berbasis `event_id`, 815 pembacaan `-40 °C` akan memicu ratusan alarm palsu di Spark serta menurunkan skor kepatuhan harian secara artifisial, sementara 2.152 duplikat akan menggandakan jumlah pesan pada agregasi 1 dan 15 menit.

3. **Kesetaraan Total Durasi Excursion Stream vs. Batch Meskipun Definisi Episode Berbeda**
   Pada pengujian `FRIDGE-001` tanggal `2026-12-06`, total durasi penyimpangan di tabel warehouse batch (`observed_seconds - compliant_seconds` = `46.170 - 43.263` = **2.907 detik**) sama persis dengan jumlah durasi dua episode *streaming* (`2.550,601 + 356,384` = **2.906,985 detik**). Perbedaan hanya muncul pada jumlah episode (`2` episode di *stream* vs. `3` excursion di *batch*) karena detektor *stream* mempertahankan satu `episode_id` melewati jeda > 5 menit, sedangkan fungsi batch `daily_cold_chain_metrics` memecah hitungan `excursion_count` setiap kali terdapat *observation gap* > 5 menit. Temuan ini penting bagi operator rumah sakit agar memahami makna hitungan episode di kedua tampilan.

---

## 9. Hasil Uji Otomatis dan Keterbatasan Sistem

- **Pengujian Otomatis:** Menjalankan `python3 -m unittest discover -s tests -v` menemukan **30 tes**. Pada environment pengujian aktual, hasilnya adalah **24 tes lulus, 6 tes diskip, dan 0 tes gagal**. Enam tes streaming diskip karena PySpark/Java tidak tersedia pada proses pengujian tersebut, sehingga jangan disajikan sebagai "30 tes lulus". Cakupan yang tersedia mencakup simulator (`test_simulator.py`), bridge (`test_bridge.py`), detektor excursion & observation-gap (`test_excursions.py`), agregasi Spark & pelacak KPI (`test_streaming.py`), serta aturan data quality, backfill deterministik, dan kepatuhan harian (`test_member2_data.py`).
- **Validasi Clean-Run (`docs/hasil-validasi.md`):** `docker compose down -v` lalu `up -d --build` dilaporkan selesai dalam **20,9 detik** (dengan cache image), dengan 12 layanan runtime aktif dan `kafka-init` selesai sebagai job satu kali dengan kode keluar 0.
- **Keterbatasan yang Diketahui:**
  1. Simulator live (`src/simulator.py`) dan backfill hanya menghasilkan suhu lemari normal 2–8 °C (kecuali skenario terencana di `backfill.py`), sehingga pengujian alert real-time menggunakan skrip probe terpisah (`scripts/alert_probe.py`).
  2. ETL membaca jendela geser 7 hari dari waktu eksekusi ETL, bukan seluruh riwayat MongoDB tanpa batas waktu.
  3. Tabel `fact_quality_report` menambahkan 3 baris baru pada setiap eksekusi ETL (untuk audit per putaran), sehingga pembacaan laporan menggunakan satu putaran tertentu.
  4. DAG `hospital_cold_chain_etl` pada awalnya berada dalam status *paused* saat Compose baru dijalankan dan menggunakan konfigurasi default Airflow (`SQLite` + executor bawaan); pengujian `realtime_sink.py` belum termasuk dalam test otomatis yang dapat dijalankan pada environment tanpa PySpark/Java.

---

## 10. Pernyataan Penggunaan AI Generatif

Sesuai ketentuan Kebijakan AI Generatif mata kuliah Pengolahan dan Integrasi Data:

- **Alat yang digunakan:** GitHub Copilot (dengan Copilot SDK di Visual Studio Code)
- **Bagian yang dibantu AI:**
  1. Perancangan struktur kode awal, penyusunan *unit test* (`tests/`), dan penelusuran *bug* konfigurasi Docker Compose serta sinkronisasi skema antar-komponen.
  2. Pembuatan *template* kueri SQL Grafana, penyusunan dokumentasi teknis (`README.md`), serta perapihan struktur laporan, slide presentasi, dan naskah demo.
- **Verifikasi & tanggung jawab kelompok:** Seluruh logika bisnis (aturan cold-chain 2–8 °C, eskalasi > 5 menit & > 30 menit, *observation gap*, aturan *data quality*, serta star schema), pengujian *end-to-end* pada Docker Compose lokal, dan analisis data di laporan ini telah dijalankan, diverifikasi langsung oleh anggota kelompok, serta dipahami oleh masing-masing pemilik komponen untuk sesi tanya jawab.
