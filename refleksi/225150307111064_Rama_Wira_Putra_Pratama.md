# Refleksi Individu Proyek Akhir PID

- **Nama:** Rama Wira Putra Pratama
- **NIM:** 225150307111064
- **Kelompok:** PID-C-04 (Topik 1 Varian B — Rumah Sakit)
- **Peran:** Anggota 3 — Infrastructure, Dashboard & Integration
- **Akun GitHub:** `@ramapratama12`
- **Issue & PR Terkait:** Issues `#1`, `#8`, `#9` · PR `#14`, `#15` , `#16`, `#17`

---

## 1. Kontribusi Teknis & Bukti Commit Git

Saya bertanggung jawab pada infrastruktur, dashboard, dan integrasi agar seluruh pipeline dapat dijalankan dari nol dan dipantau secara visual:

- **Docker Compose Core Stack (`docker-compose.yml`, `docker/`, `.env.example`, `.dockerignore` — Issue `#1`, PR `#14`, commit `25e8939`, `acec91b`, `b570997`, `11f009d`, `c3fd9a2`):**
  - Menyusun Compose untuk Mosquitto, Kafka (KRaft), `kafka-init` (pembuat topik), bridge, simulator, Spark, MongoDB sink, MongoDB, MySQL, PostgreSQL, Airflow, dan Grafana, sehingga seluruh sistem naik dengan `docker compose up -d --build`.
  - Memuat skrip SQL milik Anggota 2 otomatis saat volume database pertama dibuat, dan membangun Airflow dari `airflow/Dockerfile` miliknya.
  - Membatasi port database ke `127.0.0.1` dan menjaga data lokal serta `.env` tidak ikut ter-commit.
- **Dashboard Grafana & Realtime Sink (`grafana/`, `src/realtime_sink.py` — Issue `#8`, PR [nomor], commit `854b9d3`, `867bb81`, `760b9ab`):**
  - Membuat provisioning data source PostgreSQL dan dua dashboard yang dimuat otomatis: historis (kepatuhan, jam teramati, jam tidak teramati, excursion per lemari) dan real-time (suhu terakhir, status UPS, perangkat dalam alert, alert terbaru, agregat 1 dan 15 menit).
  - Membuat service `realtime-sink` yang menyalin data dari Kafka ke tabel `realtime_*` di PostgreSQL, karena Grafana tidak dapat membaca Kafka langsung.
  - Memastikan persentase kepatuhan dihitung hanya dari waktu teramati.
- **Integrasi & Dokumentasi (`README.md` — Issue `#9`, PR `#16`, `#17`, commit `e12f94e`, `4e7ebe9`, `7a6b2ae`):**
  - Menulis panduan menjalankan Docker Compose, tabel port, prosedur from-zero dan reset, penanganan port bentrok, dan uji alert.
  - [Lengkapi bagian issue #9 lain yang Anda kerjakan, misalnya skrip uji alert, penggabungan laporan, atau slide.]
- **Perbaikan kecil di kode anggota lain (dengan izin pemilik kode):** perulangan consumer ganda di `src/mongodb_sink.py` (commit `d7236eb`) dan `logger` yang belum didefinisikan di `src/backfill.py` (commit `c42603a`).

---

## 2. Kendala yang Dihadapi dan Cara Mengatasinya

1. **Kendala 1 — Port bentrok di laptop**
   - _Masalah:_ port 3306 dan 27017 dipakai container proyek lama, dan port 8080 dipakai aplikasi Steam sehingga Airflow tidak dapat dibuka.
   - _Solusi:_ menghentikan container lama dan memindahkan port Airflow ke 8085 lewat file `.env` lokal yang tidak ikut di-commit. Dokumentasinya ditambahkan ke README.
2. **Kendala 2 — Bug saat uji dari kondisi bersih**
   - _Masalah:_ sink MongoDB berhenti dengan `AttributeError` dan backfill gagal dengan `NameError`, padahal masing-masing komponen tampak benar.
   - _Solusi:_ membaca log container, menelusuri baris penyebab, lalu memperbaikinya setelah izin Anggota 2.
3. **Kendala 3 — Keterbatasan memori**
   - _Masalah:_ Docker hanya mendapat sekitar 6,7 GB sehingga Spark dan Airflow berat dijalankan bersamaan.
   - _Solusi:_ menyalakan service secara bertahap, membatasi memori Spark 2 GB, dan menutup aplikasi lain saat pengujian.

---

## 3. Pembelajaran yang Diperoleh

- **Teknis:** Antar-service di Docker memakai nama service (misalnya `kafka:9092`), bukan `localhost`. Skrip inisialisasi database hanya berjalan saat volume kosong. Grafana membutuhkan database sebagai perantara untuk data dari Kafka. Persentase kepatuhan harus dibagi waktu teramati agar celah pengamatan tidak dianggap patuh.
- **Kolaborasi & Rekayasa:** Uji integrasi dari kondisi bersih menemukan bug yang tidak terlihat saat komponen diuji sendiri. Sebelum mengubah kode anggota lain, saya meminta izin dan memberi tahu perubahannya. Ini adalah pertama kalinya saya memakai Git, GitHub, dan Docker, sehingga alur branch, commit, dan pull request menjadi pembelajaran terbesar.

---

## 4. Kesiapan Tanya Jawab

- **Berkas yang saya kuasai:** `docker-compose.yml`, `src/realtime_sink.py`, `grafana/provisioning/`, `grafana/dashboards/`.
- **Pengungkapan penggunaan AI:** Penyesuaian dari awal penggunaan agent mattpocock skills dengan grill with docs dengan pertanyaan yang di submit oleh saya dan anggota lain , ticketing pembagian jobdesk dengan dilanjutkan dengan implement dalam pengerjaan ticket sendiri dengan issue yang sudah ada di commit di github.