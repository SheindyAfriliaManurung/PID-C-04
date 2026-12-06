# Hospital Telemetry Simulator

The simulator in `src/simulator.py` generates 20 hospital devices:

- 8 critical-room sensors
- 8 medicine-fridge sensors
- 4 UPS/panel sensors

It publishes one reading per device approximately once per second to MQTT.
Each payload contains `device_id`, `device_type`, `location_id`, `timestamp`,
`event_id`, `delivery_id`, `data`, and `fault_injected` (the simulator's
per-reading fault labels, used by the ETL quality report).

## Setup

```bash
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install --upgrade pip setuptools
python3 -m pip install -r requirements.txt
```

Spark requires Java 17 and a Python version supported by the selected PySpark
release.

## Run

Start an MQTT broker locally, then run the simulator from the activated virtual
environment:

```bash
python3 src/simulator.py --broker localhost --port 1883 --interval 1
```

Fault rates are configurable probabilities between 0 and 1:

```bash
python3 src/simulator.py \
  --null-temp-rate 0.01 \
  --implausible-temp-rate 0.01 \
  --duplicate-rate 0.01
```

In a container where the Mosquitto service cannot start, run the broker in a
separate terminal:

```bash
mosquitto -v -p 1883
```

## MQTT topics

Readings use `hospital/<device_type>/<location_id>`.

## MQTT-to-Kafka bridge and Spark streaming

The bridge forwards MQTT payload bytes unchanged to `hospital.readings`, using
`device_id` as the Kafka key and retaining the original MQTT topic in a Kafka
header. Start it after the MQTT broker and Kafka are available:

```bash
python3 src/bridge.py \
  --mqtt-host localhost \
  --mqtt-port 1883 \
  --kafka-bootstrap-servers localhost:9092
```

The Spark job reads `hospital.readings` and publishes 1-minute and 15-minute
per-location aggregates to `hospital.aggregates`. It also detects medicine
fridge excursions and publishes alert-state events to `hospital.alerts`. The
same job consumes that topic and publishes the distinct active-device count to
`hospital.alert_device_kpi`.

Fridge compliance is 2-8 deg C inclusive. Temperatures from -20 deg C through
20 deg C are considered physically plausible; plausible readings outside the
compliance range start or continue an excursion. A Warning is emitted after
more than 5 minutes of observed excursion, and a Critical alert after more
than 30 minutes. Observation intervals longer than 5 minutes pause the
observed-duration clock and do not count as recovery. A valid in-range reading
records recovery. For example, 9.5 deg C is a valid excursion reading, while the
simulator's -40 deg C fault is ignored by the detector. Excursion processing
runs in 1-second Spark micro-batches.

Start the services in this order: MQTT broker and Kafka, bridge, Spark job,
then the simulator. The bridge and Spark process can run in separate terminals.
The Spark process requires Java and downloads the Kafka connector matching the
installed PySpark version from Maven.

Alert-state messages use this JSON shape:

```json
{
  "device_id": "FRIDGE-001",
  "location_id": "PHARMACY-F1",
  "timestamp": "2026-12-04T10:05:01+00:00",
  "event_id": "excursion-warning-id",
  "active": true,
  "severity": "warning",
  "episode_id": "excursion-episode-id",
  "episode_started_at": "2026-12-04T10:00:00+00:00",
  "episode_duration_seconds": 301.0,
  "temperature_c": 1.5,
  "source_event_id": "reading-event-id"
}
```

Warning and Critical events use `active: true`; recovery events use
`active: false` and `severity: "recovery"`. Warning and Critical escalation
events may both be active; the KPI counts each device only once. Excursion
state is stored at `checkpoints/fridge-excursion-state.json` by default and can
be changed with `--excursion-state-file`. The state snapshot and Spark
checkpoints are local and should not be committed.

Run Spark locally after Kafka is available:

```bash
python3 src/streaming.py \
  --kafka-bootstrap-servers localhost:9092 \
  --spark-master 'local[*]'
```

Spark Structured Streaming requires Java. The Spark Kafka connector matching
the installed PySpark version is resolved from Maven when the Spark job starts.

## Master data, raw storage, and historical backfill

The MySQL seed defines the 20 simulated devices, their locations, per-device
physical plausibility bounds, and cold-chain operating thresholds. Apply it to
the `hospital_master` database before running the batch ETL:

```bash
mysql -h localhost -u hospital -p hospital_master < mysql/init/001_master.sql
```

The MongoDB sink consumes both `hospital.readings` and `hospital.alerts`. It
stores every unique MQTT-to-Kafka Delivery in `raw_deliveries` and alert event
in `raw_alerts`; duplicate deliveries are retained because their `delivery_id`
is distinct, while repeated Kafka delivery of the same record is idempotent.
Start it after Kafka and MongoDB are available:

```bash
python3 -m src.mongodb_sink \
  --kafka-bootstrap-servers localhost:9092
```

The seven-day backfill writes deterministic, minute-resolution sensor
Deliveries to MongoDB. Fault rates can be configured with
`FAULT_RATE_MISSING`, `FAULT_RATE_OUT_OF_RANGE`, and `FAULT_RATE_DUPLICATE`;
`BACKFILL_SEED` and `BACKFILL_END_TIME` make a run reproducible.

```bash
python3 -m src.backfill --days 7
```

## Warehouse and scheduled batch ETL

Create the PostgreSQL `warehouse` database, then apply the star-schema DDL:

```bash
psql -h localhost -U warehouse -d warehouse -f sql/postgres_init.sql
```

The Pandas ETL reads the seven-day window from MongoDB and master data from
MySQL. It validates readings against device-specific plausibility bounds,
deduplicates by `event_id`, and reports injected-versus-caught null,
out-of-range, and duplicate faults. It loads hourly device facts, alert events,
and per-fridge daily compliance facts into PostgreSQL. Connection settings are
read from environment variables: `MYSQL_HOST`, `MYSQL_DATABASE`, `MYSQL_USER`,
`MYSQL_PASSWORD`, `MONGO_URI` (or `MONGO_HOST`, `MONGO_PORT`, `MONGO_USER`,
`MONGO_PASSWORD`, and `MONGO_DB`), `POSTGRES_HOST`, `POSTGRES_DB`,
`POSTGRES_USER`, `POSTGRES_PASSWORD`, and `REPORT_TIMEZONE` (default
`Asia/Jakarta`).
The query in `sql/queries/cold_chain_violations.sql` ranks locations, fridges,
and hours by distinct excursion episode over the latest seven days.

Run one ETL interval manually with:

```bash
python3 -c 'from src.etl import run_etl; run_etl()'
```

Airflow's `hospital_cold_chain_etl` DAG runs the same ETL every five minutes.
Build the Airflow image from the repository root with `airflow/Dockerfile` and
provide the same database environment variables to its scheduler and worker.
The DAG disables historical scheduler catchup; the explicit backfill populates
the seven-day historical window.

## Tests

```bash
python3 -m unittest discover -s tests -v
```

## Menjalankan seluruh stack dengan Docker Compose

Prasyarat: Docker Desktop (atau Docker Engine dengan plugin Compose) dan sekitar
7 GB RAM untuk Docker. Tidak perlu memasang Python, Java, atau database secara lokal.

Mulai dari kondisi bersih:

    docker compose up -d --build
    docker compose ps -a

Compose menjalankan Mosquitto, Kafka (topik dibuat otomatis oleh `kafka-init`),
MQTT-to-Kafka bridge, simulator, Spark streaming, MongoDB sink, MongoDB, MySQL,
PostgreSQL, Airflow, dan Grafana. Skrip `mysql/init/001_master.sql` dan
`sql/postgres_init.sql` dimuat otomatis saat volume database pertama kali dibuat.
Antar-service saling memanggil lewat nama service (misalnya `kafka:9092` dan
`mosquitto:1883`), bukan `localhost`.

Konfigurasi opsional: salin `.env.example` menjadi `.env` untuk mengganti port atau
kredensial. File `.env` tidak ikut di-commit. Tanpa `.env`, nilai bawaan di
`docker-compose.yml` dipakai.

### Port yang dibuka ke host

| Service | Alamat | Catatan |
|---|---|---|
| Mosquitto (MQTT) | localhost:1883 | |
| Kafka | localhost:9092 | untuk klien di luar Docker |
| Airflow | http://localhost:8080 | login bawaan `admin` / `admin`; ubah `AIRFLOW_PORT` bila bentrok |
| Grafana | http://localhost:3000 | login bawaan `admin` / `admin` |
| MongoDB | 127.0.0.1:27017 | hanya dari komputer sendiri |
| MySQL | 127.0.0.1:3306 | hanya dari komputer sendiri |
| PostgreSQL | 127.0.0.1:5432 | hanya dari komputer sendiri |

Jika sebuah port sudah dipakai program lain, isi variabel port terkait di `.env`
(misalnya `AIRFLOW_PORT=8085`), lalu jalankan ulang `docker compose up -d`.

DAG `hospital_cold_chain_etl` pada awalnya dalam keadaan paused. Aktifkan dari
antarmuka Airflow setelah MongoDB berisi data.

### Mengelola stack

    docker compose stop       # hentikan, data tetap tersimpan
    docker compose up -d      # nyalakan kembali
    docker compose down -v    # hapus container dan seluruh data lokal
    docker compose logs -f spark

Data database, checkpoint Spark, dan log Airflow bersifat lokal dan tidak
di-commit ke repository.

## Dashboard Grafana

Setelah `docker compose up -d`, buka http://localhost:3000 (login bawaan
`admin` / `admin`). Data source PostgreSQL `Warehouse` dan dua dashboard di folder
**Hospital** dimuat otomatis dari `grafana/`:

- **Monitoring Real-Time Rumah Sakit** (`/d/hospital-realtime`, segar tiap 5 detik):
  suhu terakhir ruang kritis dan lemari pendingin, status UPS, jumlah perangkat
  dalam alert, alert Warning/Critical terbaru, serta agregat 1 dan 15 menit per lokasi.
- **Analisis Historis Cold-Chain** (`/d/hospital-historis`): kepatuhan harian,
  durasi teramati, waktu tidak teramati, dan jumlah excursion per lemari
  pendingin selama tujuh hari. Persentase kepatuhan dihitung hanya dari waktu
  yang teramati, jadi celah pengamatan tidak dihitung sebagai waktu patuh.

Data real-time disalin dari Kafka ke tabel `realtime_latest`, `realtime_alert`,
dan `realtime_aggregate` di PostgreSQL oleh service `realtime-sink`. Data historis
berasal dari ETL ke `fact_cold_chain_daily`. Untuk mengisinya setelah stack naik:

    docker compose run --rm mongodb-sink python -m src.backfill --days 7
    docker compose exec -T airflow python -c 'from src.etl import run_etl; run_etl()'

## Menjalankan dari nol dan mereset

Urutan dari kondisi bersih (Git Bash di Windows):

    docker compose up -d --build
    docker compose ps -a
    docker compose run --rm mongodb-sink python -m src.backfill --days 7
    docker compose exec -T airflow python -c 'from src.etl import run_etl; run_etl()'

Dashboard real-time terisi beberapa menit setelah stack naik. Dashboard historis
kosong sampai backfill dan ETL dijalankan. ETL membaca jendela tujuh hari terakhir
dari waktu ETL dijalankan, jadi jalankan backfill dan ETL dekat waktu presentasi.

Berhenti dan lanjut lagi tanpa kehilangan data:

    docker compose stop
    docker compose start

Reset total. PERINGATAN: perintah ini menghapus semua data lokal (volume MongoDB,
MySQL, PostgreSQL, Grafana, dan Airflow):

    docker compose down -v

Tidak ada kredensial pribadi di repositori. Login bawaan adalah `admin` / `admin`
dan password database sama dengan nama user. File `.env` bersifat lokal dan tidak
boleh di-commit.

### Port bentrok

Bila port bawaan dipakai program lain, buat file `.env` di root proyek, misalnya:

    DASHBOARD_PORT=3001
    AIRFLOW_PORT=8085

Lalu buka Grafana di http://localhost:3001 dan Airflow di http://localhost:8085.
Variabel lain: `MQTT_PORT`, `KAFKA_PORT`, `MONGO_PORT`, `MYSQL_PORT`, `POSTGRES_PORT`.

## Uji alert cold-chain

Simulator hanya menghasilkan suhu lemari 2-8 C, jadi alert tidak muncul sendiri.
Skrip `scripts/alert_probe.py` mengirim pembacaan buatan ke FRIDGE-001. Hentikan
simulator dulu agar tidak menimpa lemari uji, lalu jalankan di Git Bash:

    docker compose stop simulator
    MSYS_NO_PATHCONV=1 docker compose run --rm --no-deps \
      -v "$(pwd)/scripts:/app/scripts:ro" \
      simulator python scripts/alert_probe.py --minutes 8

Warning muncul setelah lebih dari 5 menit di atas 8 C dan Critical setelah lebih
dari 30 menit. Kirim `--temp 5.0` untuk menguji recovery. Nyalakan simulator lagi
dengan `docker compose start simulator`. Hasil validasi ada di
`docs/hasil-validasi.md` dan `docs/hasil-tes.txt`.

## Persyaratan lingkungan dan pemecahan masalah

- Build pertama tanpa cache bisa memakan sekitar 15 menit (diukur di GitHub
  Codespaces). Build berikutnya jauh lebih cepat karena layer image di-cache.
- Stack membutuhkan sekitar 7 GB RAM untuk Docker. Bila Spark atau service lain
  berhenti dengan kode 137, memori kemungkinan kurang.
- Bila memakai Codespaces atau VS Code remote, buka Grafana dan Airflow lewat tab
  Ports, bukan langsung lewat localhost di browser laptop.
- Bila muncul `port is already allocated`, atur port lain lewat `.env`, misalnya
  `MYSQL_PORT=3307` atau `AIRFLOW_PORT=8085`, lalu jalankan `docker compose up -d`.
- Bila folder atau lingkungan pernah menjalankan versi lama proyek, muncul peringatan
  orphan containers. Bersihkan dengan `docker compose down -v --remove-orphans`.
  PERINGATAN: perintah ini menghapus semua data lokal proyek.
