# Arsitektur Sistem & Aliran Data (Data Flow)

Dokumen ini menjelaskan rancangan arsitektur *end-to-end* untuk **NYC Yellow Taxi Data Pipeline**, mulai dari pengambilan data publik hingga penyajian hasil analitik dan pemodelan prediktif.

---

## 1. Diagram Arsitektur & Aliran Data

```mermaid
%%{init: {'flowchart': {'nodeSpacing': 35, 'rankSpacing': 45, 'padding': 16, 'curve': 'basis'}, 'themeVariables': {'fontFamily': 'Segoe UI, Inter, sans-serif', 'fontSize': '13px'}}}%%
flowchart LR
    A("<b>NYC TLC CloudFront</b><br/><small>Parquet Bulanan & CSV Zona</small>") --> B("<b>Ingestion</b><br/><small>Download, Retry & Watermark</small>")
    B --> C[("<b>Raw Storage</b><br/><small>data/raw/ & watermark.json</small>")]
    C --> D("<b>Validasi Data</b><br/><small>Kontrak Data & Skema</small>")
    D -->|Tidak Valid| Q[("<b>Quarantine</b><br/><small>data/quarantine/ + Alasan</small>")]
    D -->|Valid| E("<b>Transformasi</b><br/><small>Cleaning, IQR Outlier & Hash ID</small>")
    E --> F[("<b>Analytical Storage</b><br/><small>DuckDB Star Schema</small>")]
    F --> G("<b>Analisis & ML</b><br/><small>EDA Chart & RandomForest</small>")

    classDef source fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef process fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px,color:#1B5E20
    classDef storage fill:#FFF8E1,stroke:#F57F17,stroke-width:2px,color:#E65100
    classDef quarantine fill:#FFEBEE,stroke:#C62828,stroke-width:2px,color:#B71C1C
    classDef analytics fill:#F3E5F5,stroke:#6A1B9A,stroke-width:2px,color:#4A148C

    class A source
    class B,D,E process
    class C,F storage
    class Q quarantine
    class G analytics

    linkStyle 3 stroke:#C62828,stroke-width:2px,color:#C62828
    linkStyle 4 stroke:#2E7D32,stroke-width:2px,color:#2E7D32
```

---

## 2. Penjelasan Setiap Lapisan (Layer)

### A. Ingestion Layer (`src/ingestion/ingest_nyc_taxi.py`)
- Mengunduh file Parquet bulanan (`2026-01` s.d. `2026-03`) dan referensi zona (`taxi_zone_lookup.csv`) dari NYC TLC CloudFront secara *streaming*.
- Menerapkan mekanisme *timeout* (60 detik), *retry* dengan *exponential backoff* (hingga 3 percobaan), serta penulisan sementara (`.part`) agar file tidak korup jika koneksi terputus.
- Menerapkan **watermarking** (`data/metadata/watermark.json`) sehingga periode yang sudah terunduh akan dilewati pada eksekusi ulang (*idempotent*).

### B. Validation & Quarantine Layer (`src/validation/validate_nyc_taxi.py`)
- Memeriksa kepatuhan terhadap kontrak data: keberadaan 9 kolom wajib, jarak tempuh positif, tarif/total positif, konsistensi waktu (`dropoff > pickup`), dan kelengkapan ID lokasi.
- Jika kolom wajib hilang, pipeline langsung menghentikan proses (*fail-fast*) dengan `ValueError`.
- Baris yang melanggar aturan kualitas dipisahkan ke `data/quarantine/` dengan tambahan kolom `_quarantine_reason` agar dapat diaudit tanpa mencemari lapisan analitik.

### C. Transformation Layer (`src/transformation/transform_nyc_taxi.py`)
- Melakukan imputasi `passenger_count` kosong atau $\le 0$ menjadi `1`.
- Menghitung durasi perjalanan (`trip_duration_min`) dalam menit serta mengekstrak `pickup_date` dan `pickup_hour`.
- Menandai *outlier* (`is_outlier = True`) menggunakan metode IQR pada `total_amount` ($> Q_3 + 1.5 \times \text{IQR}$) atau durasi $> 180$ menit, tanpa menghapus record secara permanen.
- Membangun `trip_id` deterministik secara ter-vektorisasi (`pd.util.hash_pandas_object`) dan menghapus duplikasi (`drop_duplicates(subset=["trip_id"])`) untuk performa tinggi pada jutaan baris.

### D. Analytical Storage Layer (`sql/star_schema.sql`, `src/modeling/load_star_schema.py`)
- Memuat data bersih ke **DuckDB** (`data/processed/nyc_taxi.duckdb`) dengan rancangan **Star Schema** (1 tabel fakta `fact_trips` dan 3 tabel dimensi `dim_date`, `dim_zone`, `dim_payment`).
- Menggunakan `INSERT OR REPLACE` / `INSERT OR IGNORE` agar proses *reload* tetap *idempotent* tanpa menggandakan baris.
- Menangani nilai `NULL` pada `dim_zone` (`LocationID = 265`) dengan `COALESCE(..., 'Outside of NYC')`.

### E. Analytics & ML Layer (`src/analytics/run_analytics.py`)
- Mengambil data langsung dari `fact_trips` dan `dim_zone` untuk menjaga **data lineage** (keterlacakan hasil ke tabel sumber).
- Menghasilkan visualisasi EDA (`reports/eda_borough_hourly.png`), ringkasan agregasi per *borough*, serta melatih model `RandomForestRegressor` untuk memprediksi `total_amount` dan menyimpan metriknya ke `reports/analytics_summary.json` (`allow_nan=False`).

---

## 3. Orkestrasi, Monitoring, & CI/CD

- **Orkestrasi:** Apache Airflow (`dags/nyc_taxi_pipeline_dag.py`) menjalankan 5 task berurutan dengan jadwal `@monthly` dan `catchup=False`.
- **Monitoring & Alerting:** Setiap task terhubung dengan `on_failure_callback` (`notify_failure`) yang mencatat pesan `[ALERT]` di log Airflow dan mengirim notifikasi ke `ALERT_WEBHOOK_URL` bila dikonfigurasi.
- **Alur CI/CD & Deployment:**
  1. Pengembang melakukan perubahan kode dan memvalidasi lokal (`black`, `flake8`, `pytest`).
  2. Saat `git push` atau *Pull Request* ke branch `main`, **GitHub Actions** (`.github/workflows/ci.yml`) otomatis menjalankan pemeriksaan format, linting, dan seluruh suite `pytest` di lingkungan Ubuntu Python 3.11.
  3. Setelah status CI hijau, perubahan dideploy ke lingkungan lokal yang reproduksibel menggunakan `docker compose up -d --build`.