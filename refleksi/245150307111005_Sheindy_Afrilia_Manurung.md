# Refleksi Individu Proyek Akhir PID

- **Nama:** Sheindy Afrilia Manurung
- **NIM:** 245150307111005
- **Kelompok:** PID-C-04 (Topik 1 Varian B — Rumah Sakit)
- **Peran:** Anggota 2 — Storage, Data Warehouse & Batch ETL
- **Akun GitHub:** `@SheindyAfriliaManurung`
- **Issue Terkait:** Issues `#3`, `#6`, `#7` · Koordinasi `#10`

---

## 1. Kontribusi Teknis & Bukti Pengerjaan

Saya bertanggung jawab pada bagian penyimpanan data, perancangan data warehouse, dan pengolahan data secara batch mulai dari data mentah hingga menjadi data yang siap digunakan untuk analisis:

- **MySQL & MongoDB (`mysql/init/001_master.sql`, `src/mongodb_sink.py` — Issue `#3`):**
  - Membuat database MySQL untuk menyimpan data master perangkat dan lokasi, termasuk batas suhu serta parameter operasional cold chain.
  - Mengembangkan penyimpanan data mentah menggunakan MongoDB melalui koleksi `raw_deliveries` dan `raw_alerts`, dengan identitas unik untuk membantu mencegah data duplikat.

- **Data Backfill (`src/backfill.py`):**
  - Membuat proses pembangkitan data historis selama 7 hari dengan resolusi satu menit untuk 20 perangkat rumah sakit.
  - Menyisipkan skenario penyimpangan suhu dan data tidak valid sebagai bahan pengujian proses validasi serta analisis cold chain.

- **Data Warehouse (`sql/postgres_init.sql`, `sql/queries/cold_chain_violations.sql` — Issue `#6`):**
  - Merancang data warehouse PostgreSQL menggunakan pendekatan *star schema* yang terdiri dari 4 tabel dimensi dan 4 tabel fakta.
  - Menyiapkan struktur penyimpanan untuk mendukung analisis pembacaan sensor, alert, kepatuhan suhu harian, dan laporan kualitas data.

- **Batch ETL & Data Quality (`airflow/dags/hospital_cold_chain_etl.py`, `src/etl.py`, `src/data_quality.py`, `src/cold_chain_metrics.py` — Issue `#7`):**
  - Mengembangkan pipeline ETL menggunakan Python dan Pandas yang dijadwalkan melalui Apache Airflow setiap 5 menit.
  - Membuat validasi untuk mendeteksi suhu kosong, nilai suhu tidak masuk akal, dan data duplikat, serta menghitung kepatuhan suhu dengan memperhatikan durasi penyimpangan dan *observation gap*.

---

## 2. Kendala yang Dihadapi dan Cara Mengatasinya

1. **Kendala 1 — Penanganan data kotor dan duplikat**
   - *Masalah:* Data historis yang digunakan memiliki beberapa kondisi tidak valid, seperti nilai suhu kosong, suhu tidak masuk akal, dan pengiriman data duplikat. Hal ini dapat memengaruhi hasil pengolahan dan analisis.
   - *Solusi:* Membuat proses validasi pada tahap ETL untuk memeriksa kelengkapan, kewajaran nilai suhu, dan duplikasi data sebelum dimuat ke data warehouse.

2. **Kendala 2 — Perhitungan kepatuhan suhu**
   - *Masalah:* Penentuan kepatuhan cold chain tidak hanya berdasarkan rentang suhu 2–8 °C, tetapi juga perlu memperhatikan durasi penyimpangan dan jeda pengamatan data.
   - *Solusi:* Menyesuaikan perhitungan metrik dengan parameter durasi penyimpangan dan *observation gap* agar data yang tidak terpantau tidak langsung dianggap sebagai kondisi normal.

---

## 3. Pembelajaran yang Diperoleh

- **Teknis:** Memahami penerapan penyimpanan data menggunakan MySQL dan MongoDB, perancangan *star schema* pada PostgreSQL, serta pengembangan pipeline ETL menggunakan Python, Pandas, dan Apache Airflow. Saya juga belajar bahwa kualitas data sangat berpengaruh terhadap hasil analisis sistem.
- **Kolaborasi & Rekayasa:** Belajar membagi pekerjaan berdasarkan tanggung jawab masing-masing anggota, menjaga kesesuaian struktur data antarkomponen, serta melakukan integrasi melalui GitHub agar setiap bagian sistem dapat berjalan secara terhubung.

---

## 4. Kesiapan Tanya Jawab

- **Berkas yang saya kuasai:** `mysql/init/001_master.sql`, `src/mongodb_sink.py`, `src/backfill.py`, `sql/postgres_init.sql`, `airflow/dags/hospital_cold_chain_etl.py`, `src/etl.py`, `src/data_quality.py`, dan `src/cold_chain_metrics.py`.
- **Pengungkapan penggunaan AI:** Menggunakan GitHub Copilot sebagai alat bantu untuk mencari referensi penulisan kode dan memahami beberapa kendala teknis selama pengerjaan. Implementasi tetap disesuaikan dengan kebutuhan sistem dan diuji kembali agar sesuai dengan rancangan proyek.