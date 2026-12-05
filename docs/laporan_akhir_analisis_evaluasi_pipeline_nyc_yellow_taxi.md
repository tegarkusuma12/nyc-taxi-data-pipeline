# Laporan Akhir: Pipeline Data End-to-End & Analisis NYC Yellow Taxi (Januari–Maret 2026)

| Informasi | Keterangan |
| :--- | :--- |
| **Mata Kuliah** | Praktikum Data Processing Workflow |
| **Penyusun** | Tegar Maulana Bhakti Kusuma (3324600053) — Sains Data Terapan B |
| **Dosen Pengampu** | Isbat Uzzin Nadhori, S.Kom., M.T. |
| **Sumber Data** | `fact_trips` & `dim_zone` pada `data/processed/nyc_taxi.duckdb` |

---

## 1. Ringkasan Eksekutif

Pipeline pemrosesan data *end-to-end* untuk dataset NYC Yellow Taxi periode Januari–Maret 2026 telah berhasil dibangun, diuji secara otomatis, dan diorkestrasi menggunakan Apache Airflow dalam Docker Compose. Seluruh hasil analitik pada laporan ini ditelusuri langsung (*full lineage*) ke tabel Star Schema di DuckDB (`fact_trips` dan `dim_zone`), menghasilkan pemetaan pola permintaan lintas *borough* serta model prediksi tarif `RandomForestRegressor` dengan akurasi **$R^2 = 0.771$**.

---

## 2. Hasil Analitik & Insight Utama

### A. Ringkasan Perjalanan Berdasarkan Wilayah (*Borough*)
Tabel berikut menyajikan hasil agregasi pada **9.619.723 perjalanan non-*outlier*** (`WHERE is_outlier = FALSE`):

| Borough | Total Perjalanan | Rata-rata Tarif (`total_amount`) | Rata-rata Jarak (`trip_distance`) |
| :--- | ---: | ---: | ---: |
| **Manhattan** | 8.709.627 | $24,18 | 4,61 mil |
| **Queens** | 409.619 | $36,26 | 12,66 mil |
| **Brooklyn** | 393.105 | $31,75 | 15,85 mil |
| **Bronx** | 95.487 | $32,80 | 20,49 mil |
| **Unknown** | 10.174 | $23,18 | 2,26 mil |
| **Staten Island** | 830 | $29,60 | 5,59 mil |
| **Outside of NYC** (`LocationID 265`) | 792 | $33,57 | 8,66 mil |
| **EWR** (Newark Airport) | 89 | $37,11 | 0,76 mil |

**Temuan Utama:**
1. **Konsentrasi Permintaan di Manhattan:** Sekitar **90,5%** dari total perjalanan taksi kuning berasal dari Manhattan dengan karakter perjalanan jarak pendek-menengah (rata-rata 4,61 mil, tarif $24,18).
2. **Karakter Tarif Wilayah Luar & Bandara:** Queens ($36,26) dan EWR ($37,11) mencatat rata-rata tarif tertinggi karena dominasi perjalanan menuju/dari bandara (JFK, LaGuardia, Newark) yang kerap dikenakan biaya tol serta *airport surcharge*.
3. **Visualisasi EDA:** Distribusi volume perjalanan per *borough* dan pola permintaan per jam (0–23) tersimpan pada `reports/eda_borough_hourly.png`.

---

## 3. Evaluasi Performa Model Prediksi Tarif

Model regresi **`RandomForestRegressor`** (`n_estimators=50`, `max_depth=12`) dilatih pada sampel 50.000 baris non-*outlier* dari `fact_trips` (rasio *train/test* 80:20) dengan fitur `trip_distance`, `trip_duration_min`, `pickup_hour`, `passenger_count`, `pickup_location_id`, dan `dropoff_location_id` untuk memprediksi `total_amount`.

| Metrik Evaluasi | Nilai | Interpretasi |
| :--- | ---: | :--- |
| **MAE** (*Mean Absolute Error*) | **$3,295** | Rata-rata selisih prediksi tarif terhadap tarif aktual sekitar $3,30 per perjalanan. |
| **RMSE** (*Root Mean Squared Error*) | **$5,190** | Menunjukkan masih terdapat sebagian kecil perjalanan dengan variansi biaya tambahan (tol/tip) yang lebih tinggi. |
| **$R^2$ Score** | **0,771** | Sebanyak **77,1%** variasi `total_amount` dapat dijelaskan oleh fitur jarak, durasi, waktu, dan lokasi. |

---

## 4. Dampak Keputusan Cleaning, Karantina, & Penandaan Outlier

1. **Karantina Data Anomali:** Memisahkan record dengan `trip_distance <= 0`, `fare_amount <= 0`, `total_amount <= 0`, atau `dropoff <= pickup` mencegah distorsi negatif pada rata-rata tarif dan mencegah model belajar dari transaksi batal/koreksi sistem.
2. **Penanganan `LocationID = 265` (`Outside of NYC`):** Pada data mentah `taxi_zone_lookup.csv`, kolom `Borough` bernilai `"N/A"` sehingga dibaca sebagai `NULL` dan sempat memunculkan `NaN` (tidak valid JSON) pada hasil agregasi. Penerapan `COALESCE(z.borough, 'Outside of NYC')` dan `allow_nan=False` menjamin integritas format output.
3. **Dampak Penandaan Outlier (`is_outlier`):** Sebagai contoh nyata pada `LocationID = 265`, tercatat **2.011 perjalanan** di `fact_trips`, namun hanya **792 perjalanan** yang masuk ke agregasi non-*outlier*. Sebanyak **1.219 perjalanan** (60,6%) ditandai sebagai *outlier* karena perjalanan dari luar batas NYC umumnya bertarif jauh di atas batas atas IQR. Dengan menyimpan flag `is_outlier` (bukan menghapus baris), tim analitik tetap dapat mengaudit transaksi ekstrem sekaligus menjaga stabilitas pelatihan model regresi.
4. **Optimasi Deduplikasi & Hash ID:** Penggantian hashing baris-per-baris (`hashlib.md5`) ke hashing ter-vektorisasi (`pd.util.hash_pandas_object`) memangkas waktu transformasi jutaan baris dari hitungan menit menjadi puluhan detik sambil tetap menjamin *idempotency* pada `fact_trips`.

---

## 5. Keterbatasan & Rekomendasi

### Keterbatasan
- **Tip Tunai Tidak Tercatat:** `total_amount` untuk pembayaran tunai tidak mencakup tip, sehingga menciptakan *noise* alami pada target prediksi model (berkontribusi pada MAE $3,30).
- **Ketiadaan Fitur Eksternal:** Model belum menyertakan variabel cuaca, hari libur nasional, atau biaya tol spesifik per rute yang memengaruhi tarif akhir.
- **Lingkungan Airflow Lokal:** Eksekusi lokal menggunakan `SequentialExecutor` dan SQLite untuk efisiensi memori laptop, sehingga belum cocok untuk beban *concurrency* produksi.

### Rekomendasi Pengembangan Selanjutnya
1. **Rekayasa Fitur Lanjutan:** Menambahkan fitur interaksi rute (`pickup_location_id` → `dropoff_location_id`), indikator hari kerja vs. akhir pekan dari `dim_date`, serta memprediksi `fare_amount` secara terpisah dari `tip_amount`.
2. **Eksperimen Model:** Membandingkan `RandomForestRegressor` dengan *Gradient Boosting* (`LightGBM` atau `XGBoost`) untuk menurunkan MAE dan RMSE.
3. **Peningkatan Infrastruktur Produksi:** Beralih ke `LocalExecutor`/`CeleryExecutor` dengan PostgreSQL sebagai metadata DB Airflow apabila pipeline dijalankan pada server produksi.