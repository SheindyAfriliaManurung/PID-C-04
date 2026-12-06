# Hasil validasi clean-run (dikumpulkan 2026-12-06)

- docker compose down -v lalu up -d --build: 20,9 detik (dengan cache image), 12 service Up, kafka-init Exited (0)
- Backfill 7 hari: 41,8 detik; 203.630 Deliveries; injected null=1.597, implausible=756, duplicate=2.030
- ETL manual: 14,1 detik
- Warehouse: fact_cold_chain_daily=64, fact_reading_hourly=3.380
- Tes otomatis: 30 tes OK (lihat docs/hasil-tes.txt)

## Data quality (satu putaran ETL, jendela 7 hari, report_id 7-9, 2026-12-06 05:09:36 UTC)
- null_temp_c: injected=1692, caught=1692
- implausible_temp_c: injected=815, caught=815
- duplicate_delivery: injected=2152, caught=2152
- total_raw_deliveries dalam jendela: 216152 (MongoDB keseluruhan: 216775)

## Uji alert (probe buatan ke FRIDGE-001, 9,5 C tiap 5 detik, 2026-12-06 UTC)
- Episode mulai 05:16:22,4. Warning: ambang 05:21:22,4, tercatat 05:21:23,7 (sekitar 1,3 detik), durasi 300,039 detik
- Critical: ambang 05:46:22,4, tercatat 05:46:27,6 (sekitar 5,2 detik), durasi 1.804,06 detik
- Recovery (5,0 C): tercatat 05:58:54,6 (sekitar 1,6 detik setelah pembacaan), durasi 2.550,601 detik, active=false
- Jeda antar-probe sekitar 89 detik (di bawah 5 menit) ikut dihitung sebagai durasi episode
- Satu Warning dan satu Critical per episode, episode_id sama di ketiga alert

## Uji Observation-gap (FRIDGE-001, 2026-12-06 UTC)
- 3 menit 9,5 C (06:04:39 sampai 06:07:39), jeda tanpa data sekitar 6 menit, lalu 3 menit 9,5 C (06:13:40 sampai 06:16:40), lalu 5,0 C
- Warning tercatat 06:15:46,6 dengan durasi 300,034 detik (jeda tidak dihitung, jam dinding sekitar 12 menit)
- Recovery tercatat 06:16:43,6 dengan durasi 356,384 detik, episode_id sama (episode tidak dimulai ulang)
- Tidak ada Critical karena durasi teramati hanya sekitar 356 detik

## Cold-chain harian dan keterbatasan (FRIDGE-001, 2026-12-06)
- fact_cold_chain_daily: observed 46.170 detik, compliant 43.263 detik, kepatuhan 93,70%, excursion_count 3, estimasi 48 menit
- Waktu penyimpangan batch (2.907 detik) sama dengan jumlah durasi dua episode stream (2.550,601 + 356,384 = 2.906,985 detik)
- Definisi berbeda: stream memakai satu episode_id yang bertahan melewati Observation-gap (2 episode); batch memecah excursion di jeda lebih dari 5 menit (3 excursion)
- Simulator live dan backfill hanya menghasilkan suhu lemari 2-8 C, sehingga penyimpangan hanya berasal dari probe buatan (scripts/alert_probe.py)
- ETL membaca jendela 7 hari yang bergeser dari waktu ETL berjalan, bukan seluruh isi MongoDB
- fact_quality_report menumpuk 3 baris baru tiap putaran ETL; angka laporan memakai satu putaran saja
- Tes otomatis belum mencakup realtime_sink.py; Observation-gap end-to-end diuji manual
- Airflow memakai SQLite dan SequentialExecutor
