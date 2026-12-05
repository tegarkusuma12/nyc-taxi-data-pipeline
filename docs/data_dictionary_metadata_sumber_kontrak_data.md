# Data Dictionary, Metadata Sumber, & Kontrak Data

Dokumen ini memuat 7 informasi wajib sumber data publik, kontrak data (*data contract*) yang diterapkan pada tahap validasi, serta skema tabel **Star Schema** pada DuckDB.

---

## 1. Metadata Sumber Data Publik (7 Informasi Wajib)

| Atribut | Keterangan |
| :--- | :--- |
| **1. Tautan Sumber** | `https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page` |
| **2. Pemilik / Penerbit Data** | New York City Taxi and Limousine Commission (NYC TLC) |
| **3. Lisensi / Ketentuan Penggunaan** | NYC Open Data — data publik Pemerintah Kota New York, bebas diakses dan digunakan untuk keperluan publik, edukasi, dan penelitian. |
| **4. Tanggal Akses / Unduh** | 5 Desember 2026 |
| **5. Versi / Periode Data** | Januari–Maret 2026 (`yellow_tripdata_2026-01.parquet`, `2026-02.parquet`, `2026-03.parquet`) dan referensi `taxi_zone_lookup.csv`. |
| **6. Unit Observasi** | 1 baris merepresentasikan 1 perjalanan taksi kuning (*NYC yellow taxi trip*). |
| **7. Keterbatasan Dataset** | (1) `tip_amount` hanya mencatat tip pembayaran kartu kredit (tip tunai tidak tercatat); (2) `passenger_count` diinput manual oleh pengemudi sehingga kerap bernilai `0` atau `NULL`; (3) `LocationID = 265` (*Outside of NYC*) memiliki kolom `Borough = "N/A"` yang ditafsirkan sebagai `NULL` oleh parser CSV; (4) terdapat record anomali (jarak/tarif negatif atau waktu turun sebelum waktu naik) yang harus dikarantina. |

---

## 2. Kontrak Data (Data Contract — Tahap Validasi)

Setiap file Parquet mentah wajib memenuhi aturan berikut sebelum masuk ke tahap transformasi:

| Kolom Wajib | Tipe Data | Aturan Kualitas | Penanganan Pelanggaran |
| :--- | :--- | :--- | :--- |
| `tpep_pickup_datetime` | `TIMESTAMP` | Tidak null; harus `< tpep_dropoff_datetime` | Karantina (`DROPOFF_BEFORE_PICKUP`) |
| `tpep_dropoff_datetime` | `TIMESTAMP` | Tidak null; harus `> tpep_pickup_datetime` | Karantina (`DROPOFF_BEFORE_PICKUP`) |
| `trip_distance` | `DOUBLE` | `> 0` (mil) | Karantina (`INVALID_DISTANCE`) |
| `fare_amount` | `DOUBLE` | `> 0` (USD) | Karantina (`INVALID_FARE`) |
| `total_amount` | `DOUBLE` | `> 0` (USD) | Karantina (`INVALID_TOTAL`) |
| `PULocationID` | `INTEGER` | Tidak null | Karantina (`NULL_LOCATION`) |
| `DOLocationID` | `INTEGER` | Tidak null | Karantina (`NULL_LOCATION`) |
| `passenger_count` | `INTEGER` | Boleh null/0 di mentah; diimputasi ke `1` saat transformasi | Imputasi di tahap transformasi |
| `payment_type` | `INTEGER` | Kode referensi metode pembayaran (1–6) | Dipetakan ke `dim_payment` |

*Catatan:* Jika salah satu dari 9 kolom wajib tidak ditemukan di skema file mentah, modul validasi akan memicu `ValueError` (*fail-fast*) dan memicu *alerting* di Airflow.

---

## 3. Skema Analytical Storage (Star Schema — DuckDB)

Database disimpan di `data/processed/nyc_taxi.duckdb` dengan 1 tabel fakta dan 3 tabel dimensi:

### A. Tabel Fakta: `fact_trips`
| Kolom | Tipe | Constraint | Deskripsi |
| :--- | :--- | :--- | :--- |
| `trip_id` | `VARCHAR` | `PRIMARY KEY` | Hash deterministik ter-vektorisasi untuk menjaga keunikan baris (*idempotency*). |
| `date_key` | `INTEGER` | FK → `dim_date` | Kunci tanggal format `YYYYMMDD`. |
| `pickup_location_id` | `INTEGER` | FK → `dim_zone` | ID zona lokasi jemput (`PULocationID`). |
| `dropoff_location_id` | `INTEGER` | FK → `dim_zone` | ID zona lokasi antar (`DOLocationID`). |
| `payment_type_id` | `INTEGER` | FK → `dim_payment` | ID metode pembayaran. |
| `pickup_hour` | `INTEGER` | 0–23 | Jam penjemputan. |
| `passenger_count` | `INTEGER` | $\ge 1$ | Jumlah penumpang setelah imputasi. |
| `trip_distance` | `DOUBLE` | $> 0$ | Jarak perjalanan (mil). |
| `trip_duration_min` | `DOUBLE` | $> 0$ | Durasi perjalanan (menit). |
| `fare_amount` | `DOUBLE` | $> 0$ | Tarif dasar argo (USD). |
| `tip_amount` | `DOUBLE` | $\ge 0$ | Jumlah tip kartu kredit (USD). |
| `total_amount` | `DOUBLE` | $> 0$ | Total biaya perjalanan (USD) — target prediksi model. |
| `is_outlier` | `BOOLEAN` | `TRUE` / `FALSE` | Penanda *outlier* berdasarkan IQR `total_amount` atau durasi $> 180$ menit. |
| `batch_period` | `VARCHAR` | `YYYY-MM` | Periode batch sumber (contoh: `2026-01`). |

### B. Tabel Dimensi: `dim_date`
| Kolom | Tipe | Constraint | Deskripsi |
| :--- | :--- | :--- | :--- |
| `date_key` | `INTEGER` | `PRIMARY KEY` | Kunci tanggal format `YYYYMMDD`. |
| `full_date` | `DATE` | - | Tanggal lengkap (`YYYY-MM-DD`). |
| `year`, `month`, `day` | `INTEGER` | - | Komponen tahun, bulan, dan hari. |
| `day_of_week` | `INTEGER` | 0–6 | Indeks hari dalam seminggu. |

### C. Tabel Dimensi: `dim_zone`
| Kolom | Tipe | Constraint | Deskripsi |
| :--- | :--- | :--- | :--- |
| `location_id` | `INTEGER` | `PRIMARY KEY` | ID zona resmi NYC TLC (1–265). |
| `borough` | `VARCHAR` | Not null (`COALESCE`) | Nama wilayah (*borough*); `LocationID 265` diisi `'Outside of NYC'`. |
| `zone_name` | `VARCHAR` | - | Nama spesifik zona jemput/antar. |
| `service_zone` | `VARCHAR` | Not null (`COALESCE`) | Kategori zona layanan taksi. |

### D. Tabel Dimensi: `dim_payment`
| Kolom | Tipe | Constraint | Deskripsi |
| :--- | :--- | :--- | :--- |
| `payment_type_id` | `INTEGER` | `PRIMARY KEY` | Kode pembayaran (1–6). |
| `payment_name` | `VARCHAR` | - | Deskripsi: `Credit card`, `Cash`, `No charge`, `Dispute`, `Unknown`, `Voided trip`. |