# Refleksi Individu Proyek Akhir PID

- **Nama:** Ihwan Ridwan S Maulidian
- **NIM:** 245150307111063
- **Kelompok:** PID-C-04 (Topik 1 Varian B — Rumah Sakit)
- **Peran:** Anggota 1 — Ingestion & Real-Time Streaming
- **Akun GitHub:** `@ihwanridwanAJH`
- **Issue & PR Terkait:** Issues `#2`, `#4`, `#5` · PR `#11`, `#12`, `#13`

---

## 1. Kontribusi Teknis & Bukti Commit Git

Saya bertanggung jawab pada jalur _ingestion_ dan _stream processing_ mulai dari pembangkitan telemetri hingga deteksi pelanggaran _cold-chain_ secara _real-time_:

- **Simulator Python (`src/simulator.py`, `tests/test_simulator.py` — PR `#11`, commit `ffb617d`):**
  - Membangun simulator 20 perangkat rumah sakit (`8` sensor ruang kritis, `8` lemari pendingin, `4` UPS) dengan laju ~1 pesan/detik ke MQTT (`hospital/<device_type>/<location_id>`).
  - Merancang pemisahan `event_id` (identitas pembacaan logis) dan `delivery_id` (identitas transmisi), serta menyisipkan 3 jenis data kotor secara terkontrol (`null_temp_c`, `implausible_temp_c` = `-40.0 °C`, dan `duplicate_delivery`).
- **MQTT-to-Kafka Bridge & Spark Windowed Aggregation (`src/bridge.py`, `src/streaming.py`, `tests/test_bridge.py`, `tests/test_streaming.py` — PR `#12`, commit `d04802e`):**
  - Meneruskan payload MQTT secara utuh ke Kafka `hospital.readings` menggunakan `device_id` sebagai partition key dan mempertahankan `mqtt_topic` di header.
  - Mengimplementasikan agregasi _event-time_ 1 menit dan 15 menit per lokasi dengan `dropDuplicatesWithinWatermark(["event_id"])` ke topik `hospital.aggregates`, serta `AlertDeviceTracker` ke `hospital.alert_device_kpi`.
- **Detektor Cold-Chain Excursion (`src/excursions.py`, `tests/test_excursions.py` — PR `#13`, commit `46fb8d2`):**
  - Mengimplementasikan `FridgeExcursionDetector` untuk rentang patuh 2–8 °C inklusif, eskalasi **Warning** (> 5 menit) dan **Critical** (> 30 menit), event **Recovery**, penyaringan nilai tidak plausibel (`-20` s.d. `20 °C`), dan penghentian durasi pada _observation gap_ > 5 menit.

---

## 2. Kendala yang Dihadapi dan Cara Mengatasinya

1. **Kendala 1 — Menjaga state excursion & deduplikasi saat Spark micro-batch restart / observation gap**
   - _Masalah:_ penanganan jeda > 5 menit agar tidak dianggap recovery atau pengunduhan konektor Spark-Kafka
   - _Solusi:_ persistensi JSON state atomik via os.replace di FridgeExcursionDetector dan unit test pada test_excursions.py
2. **Kendala 2 — Alokasi memori yang lumayan membuat progress terhambat dengan anggota lain**
   - _Masalah:_ Tiap progress task tersendat dan terhambat dikala kepenuhan RAM dan storage internal.
   - _Solusi:_ pengerjaan secara berkala dan alokasi memori dengan tidak membuka banyak aplikasi dan ruang kosong yang ditambah.

---

## 3. Pembelajaran yang Diperoleh

- **Teknis:** `Memahami perbedaan semantic event_id vs delivery_id untuk menjaga raw audit sekaligus deduplikasi stream; pentingnya event-time watermark serta state persistence pada Spark Structured Streaming.
- **Kolaborasi & Rekayasa:** `Menjaga kontrak JSON sejak awal agar Anggota 2 dan Anggota 3 bisa bekerja paralel tanpa saling menunggu.
  Memverifikasi logika edge-case dengan 27 unit test di bagian streaming/ingestion.

---

## 4. Kesiapan Tanya Jawab

- **Berkas yang saya kuasai:** `src/simulator.py`, `src/bridge.py`, `src/streaming.py`, `src/excursions.py`.
- **Pengungkapan penggunaan AI:** `Penyesuaian dari awal penggunaan agent mattpocock skills dengan grill with docs dengan pertanyaan yang di submit oleh saya dan anggota lain , ticketing pembagian jobdesk dengan dilanjutkan dengan implement dalam pengerjaan ticket sendiri dengan issue yang sudah ada di commit di github.
