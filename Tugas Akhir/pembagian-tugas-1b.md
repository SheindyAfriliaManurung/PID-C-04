# Pembagian Tugas PID-C-04 — Topik 1B Rumah Sakit

Dokumen ini khusus untuk pembagian tugas. Nama Anggota 1–3 adalah placeholder untuk diganti dengan nama dan NIM anggota kelompok.

## Pembagian tanggung jawab

### Anggota 1 — Simulator, ingestion, dan streaming

- Membuat simulator Python untuk minimal 20 perangkat sesuai TOPIK-1 Varian B: 8 sensor ruang kritis, 8 lemari pendingin obat/vaksin, dan 4 UPS atau panel listrik.
- Menyiapkan pesan JSON dengan field wajib `device_id`, `device_type`, `location_id`, `timestamp`, dan `data`, lalu mengirimkannya melalui MQTT.
- Menghubungkan aliran MQTT ke Kafka melalui bridge dan mengolahnya dengan Spark Structured Streaming.
- Membuat agregat windowed 1 dan 15 menit, serta mendeteksi excursion suhu lemari pendingin di luar 2–8 °C. Hitung durasi sejak suhu keluar rentang hingga kembali ke rentang; keluarkan alert warning setelah >5 menit dan critical setelah >30 menit.
- Menyisipkan tiga jenis data kotor secara terkontrol pada simulator: `temp_c` null, suhu di luar rentang fisik, dan pesan duplikat. Catat jumlah yang disisipkan untuk tiap jenis.

**Keluaran:** simulator dan konfigurasi perangkat, alur MQTT–Kafka, pemrosesan streaming, agregat, alert cold-chain, serta jumlah data kotor yang disisipkan.

### Anggota 2 — Penyimpanan, master data, dan warehouse

- Menyimpan pesan mentah dari Kafka ke MongoDB.
- Menyusun master data di MySQL untuk perangkat, lokasi/ruang, dan ambang batas, termasuk referensi rentang suhu lemari pendingin 2–8 °C.
- Mendesain dan memuat data warehouse berbentuk star schema dengan minimal satu tabel fakta dan tiga dimensi. Tentukan pilihan PostgreSQL atau MySQL bersama kelompok.
- Menyiapkan data historis minimal tujuh hari untuk backfill warehouse dan kebutuhan pemuatan berkala.

**Keluaran:** koleksi raw MongoDB, skema dan data master MySQL, rancangan serta tabel warehouse, dan data historis untuk backfill.

### Anggota 3 — ETL, data quality, orkestrasi, dashboard, dan integrasi

- Membuat ETL Pandas dan pemeriksaan data quality untuk mendeteksi serta menangani `temp_c` null, suhu di luar rentang fisik, dan pesan duplikat. Laporkan jumlah yang disisipkan dibandingkan jumlah yang tertangkap untuk tiap jenis.
- Menjadwalkan ETL dan pemuatan warehouse melalui Airflow DAG.
- Membuat dashboard real-time dan historis. Tampilkan alert cold-chain serta laporan harian per lemari pendingin yang memuat persentase waktu patuh dan jumlah excursion. Pilih Grafana atau Flask bersama kelompok.
- Mengintegrasikan layanan melalui Docker Compose dan mengoordinasikan penggabungan README, laporan, slide, dan video demo.

**Keluaran:** ETL dan aturan data quality, Airflow DAG, dashboard, konfigurasi integrasi Docker Compose, serta berkas dokumentasi/demo yang telah digabungkan.

## Milestone dan koordinasi

| Milestone | Tanggung jawab utama |
|---|---|
| W1 — Proposal | Anggota 1 menyiapkan daftar perangkat dan skema pesan; Anggota 2 menyiapkan rancangan master data dan warehouse; Anggota 3 mengoordinasikan diagram arsitektur. Semua anggota menyepakati pembagian peran dan Varian 1B. |
| W3 — Checkpoint 1 | Anggota 1 menangani simulator → MQTT → Kafka dan agregat Spark; Anggota 2 menangani penyimpanan raw di MongoDB. Semua anggota membantu integrasi aliran data. |
| W5 — Checkpoint 2 | Anggota 3 menangani Airflow, ETL, data quality, dan dashboard; Anggota 2 memastikan warehouse terisi; Anggota 1 memastikan alert cold-chain berjalan. Semua anggota mengintegrasikan dan menyiapkan demo. |
| W6 — Final | Setiap anggota menyumbang penjelasan dan materi untuk komponen miliknya. Anggota 3 mengoordinasikan penggabungan laporan, slide, dan video demo; setiap anggota menulis refleksi individu. |

Setiap anggota wajib memiliki setidaknya satu komponen yang terlihat dalam riwayat commit Git, ikut integrasi ujung-ke-ujung, dan mampu menjelaskan kontribusinya saat tanya jawab.