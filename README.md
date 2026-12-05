# NYC Yellow Taxi End-to-End Data Pipeline (Januari–Maret 2026)

Pipeline pemrosesan data *end-to-end* untuk mengolah dataset perjalanan NYC Yellow Taxi (Januari–Maret 2026) dari sumber publik mentah hingga menjadi *analytical storage* berbasis **Star Schema (DuckDB)**, visualisasi eksploratif (EDA), serta model prediksi tarif perjalanan (`RandomForestRegressor`).

---

## 1. Ringkasan Masalah & Pertanyaan Analitik

Data perjalanan taksi perkotaan dihasilkan dalam skala jutaan baris per bulan dan kerap mengandung anomali (tarif/jarak negatif, waktu turun lebih awal dari waktu naik, jumlah penumpang kosong, hingga zona luar NYC tanpa nama *borough*). Tanpa pipeline yang tervalidasi dan terlacak (*traceable*), analisis Sains Data rentan menghasilkan insight yang bias.

**Pertanyaan Analitik Utama:**

1. Bagaimana pola permintaan perjalanan dan rata-rata tarif NYC Yellow Taxi berdasarkan wilayah (*borough*) serta jam jemput (*pickup hour*)?
2. Seberapa akurat model regresi dalam memprediksi `total_amount` berdasarkan jarak tempuh, durasi perjalanan, zona jemput/antar, jumlah penumpang, dan jam perjalanan?
3. Bagaimana dampak aturan validasi/karantina serta penandaan *outlier* terhadap distribusi metrik perjalanan?

---

## 2. Dataset

- **Sumber Data:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- **Periode:** Januari–Maret 2026 (`yellow_tripdata_2026-01.parquet` s.d. `2026-03.parquet`) + `taxi_zone_lookup.csv`
- **Lisensi:** NYC Open Data (data publik Pemerintah Kota New York)
- **Sampel di Repository:** `data/sample/yellow_tripdata_sample.parquet` (1.000 baris; data mentah penuh dikecualikan melalui `.gitignore`).
- **Detail Lengkap:** Lihat [`docs/data_dictionary.md`](docs/data_dictionary.md).

---

## 3. Arsitektur & Teknologi

Pipeline terdiri dari 5 tahap terpisah yang diorkestrasi secara *idempotent*:
`Ingestion (Watermark)` → `Validasi & Karantina` → `Transformasi & Hash ID` → `DuckDB Star Schema` → `EDA & Prediksi Tarif`.

Detail diagram alur data tersedia di [`docs/architecture.md`](docs/architecture.md).

| Komponen                          | Teknologi                                                                         |
| :-------------------------------- | :-------------------------------------------------------------------------------- |
| **Bahasa & Pemrosesan**     | Python 3.11, Pandas, PyArrow                                                      |
| **Analytical Storage**      | DuckDB (Star Schema: `fact_trips`, `dim_date`, `dim_zone`, `dim_payment`) |
| **Analytics & ML**          | Scikit-learn (`RandomForestRegressor`), Matplotlib                              |
| **Orkestrasi & Deployment** | Apache Airflow 2.10.4, Docker & Docker Compose                                    |
| **Testing & Linting**       | Pytest (`unit`, `data_quality`, `dags`), Black, Flake8                      |
| **CI/CD**                   | GitHub Actions (`.github/workflows/ci.yml`)                                     |

---

## 4. Struktur Repository

```text
.
├── .github/workflows/ci.yml        # Pipeline CI (Black, Flake8, Pytest)
├── dags/nyc_taxi_pipeline_dag.py   # Definisi DAG Airflow + Alerting
├── src/
│   ├── ingestion/                  # Download Parquet/CSV + Watermarking
│   ├── validation/                 # Kontrak data & karantina anomali
│   ├── transformation/             # Cleaning, IQR outlier, vectorized hash ID
│   ├── modeling/                   # Loader Star Schema ke DuckDB
│   └── analytics/                  # Query analitik, chart EDA, model prediksi
├── sql/star_schema.sql             # DDL tabel fakta dan dimensi
├── tests/                          # Unit test, data quality test, & DAG test
├── data/sample/                    # Sampel 1.000 baris data mentah
├── docs/                           # Arsitektur & Data Dictionary
├── reports/                        # Laporan akhir, ringkasan JSON, & grafik EDA
├── Dockerfile                      # Image Airflow kustom
├── docker-compose.yml              # Deployment lokal Airflow
├── requirements.txt                # Dependensi Python
├── pytest.ini & .flake8            # Konfigurasi test & linter
└── .env.example                    # Template variabel lingkungan (tanpa secret)
```

---

## 5. Cara Instalasi

### Prasyarat

- Python 3.11+
- Docker Desktop (untuk menjalankan Apache Airflow)
- Git

### Langkah Setup

```powershell
# 1. Clone repository
git clone https://github.com/<username>/<nama-repo>.git
cd <nama-repo>

# 2. Install dependensi Python
pip install -r requirements.txt

# 3. Salin template environment (opsional, untuk konfigurasi webhook alert)
Copy-Item .env.example .env
```

---

## 6. Cara Menjalankan Pipeline

### A. Eksekusi Manual per Modul (Lokal)

Jalankan seluruh tahap secara berurutan dari root proyek:

```powershell
python -m src.ingestion.ingest_nyc_taxi
python -m src.validation.validate_nyc_taxi
python -m src.transformation.transform_nyc_taxi
python -m src.modeling.load_star_schema
python -m src.analytics.run_analytics
```

### B. Eksekusi Terorkestrasi & Terjadwal (Airflow + Docker Compose)

```powershell
# 1. Build image dan jalankan Airflow
docker compose up -d --build

# 2. Pastikan container aktif
docker compose ps
```

1. Buka Airflow UI di **`http://localhost:8080`** (login: `admin` / `admin`).
2. Aktifkan *toggle* DAG **`nyc_taxi_end_to_end_pipeline`** (terjadwal otomatis **`@monthly`** dengan `catchup=False`).
3. Klik tombol **Play (Trigger DAG)** untuk eksekusi manual.
4. Setelah selesai, matikan container dengan `docker compose down`.

### C. Menjalankan Linting & Automated Testing

```powershell
black --check src/ dags/ tests/
flake8 src/ dags/ tests/
pytest -v tests/
```

---

## 7. Ringkasan Hasil Analitik

Dari ~9,62 juta perjalanan non-*outlier* yang teragregasi langsung dari tabel `fact_trips` dan `dim_zone`:

- **Dominasi Wilayah:** **Manhattan** menyumbang **8.709.627 perjalanan** (~90,5% volume) dengan rata-rata tarif **$24,18** dan jarak **4,61 mil**.
- **Tarif & Jarak Tertinggi:** **Queens** (409.619 perjalanan, rata-rata tarif **$36,26**) dan **Bronx** (rata-rata jarak **20,49 mil**) mencerminkan perjalanan jarak jauh dan akses bandara.
- **Performa Model Prediksi (`RandomForestRegressor`):**
  - **MAE:** `$3.295`
  - **RMSE:** `$5.190`
  - **$R^2$ Score:** `0.771`

Pembahasan mendalam mengenai dampak *cleaning*, evaluasi model, keterbatasan, dan rekomendasi tersedia di [`reports/final_report.md`](reports/final_report.md).
