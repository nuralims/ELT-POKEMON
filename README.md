# POKEMON_ELT

Dokumentasi ini merangkum alur kerja, dependensi, dan tata cara menjalankan proyek **POKEMON_ELT** yang mengekstraksi data API Pokemon, memuatnya ke PostgreSQL, lalu memodelkannya dengan dbt. Seluruh pipeline dikemas di atas Docker sehingga dapat direplikasi di lingkungan apa pun.

## Ikhtisar Arsitektur

- **Extract**: Apache Airflow memanggil API Pokemon untuk mengambil metadata Pokemon, tipe, dan statistik dasar.
- **Load**: Data mentah dimasukkan ke tabel staging PostgreSQL melalui koneksi yang dikelola Airflow.
- **Transform**: dbt menjalankan model dim dan fact guna menghasilkan mart analitik yang konsisten.
- **Serve**: Hasil akhir siap dikonsumsi BI/analisis ad-hoc atau diekspor sebagai CSV/Parquet.

```
[Pokemon REST API] → [Airflow DAG `poke_to_pg`] → [PostgreSQL staging] → [dbt models] → [Warehouse marts]
```

## Tooling

| Tool                    | Peran Utama                                            |
| ----------------------- | ------------------------------------------------------ |
| Apache Airflow          | Orkestrasi ETL dan penjadwalan DAG `poke_to_pg`        |
| dbt Core                | Transformasi SQL terkelola (dimensional & fact models) |
| PostgreSQL              | Penyimpanan data staging dan mart                      |
| Docker & docker-compose | Penyusunan layanan Airflow, dbt, dan database          |
| Python                  | Skrip ekstraksi dan dependensi ETL                     |

## Struktur Direktori

| Folder     | Isi Penting                                       |
| ---------- | ------------------------------------------------- |
| `config/`  | Variabel koneksi dan kredensial (terskip Git).    |
| `dags/`    | DAG Airflow `poke_to_pg` serta modul pendukung.   |
| `dbt/`     | Proyek dbt lengkap (models, target, profil, log). |
| `logs/`    | Arsip log Airflow untuk debugging.                |
| `plugins/` | Hook/Operator kustom Airflow bila dibutuhkan.     |

## Prasyarat

1. Docker Desktop 4.x dan docker-compose plugin.
2. Python 3.10+ (opsional bila ingin menjalankan skrip di luar kontainer).
3. Koneksi internet untuk memanggil API Pokemon.
4. File `.env` berisi credential database serta variabel API (lihat `.env.example` bila tersedia).

## Cara Menjalankan

1. **Siapkan environment**
   - Duplikasi berkas contoh yang sudah tersedia: `Copy-Item .env.example .env`.
   - Pastikan nilai di `.env` selaras dengan layanan pada repo ini, misalnya:

```
AIRFLOW_UID=50000
BASE_URL=https://pokeapi.co/api/v2/pokemon
```

2. **Build & start layanan**
   - Build image lokal terlebih dahulu: `docker-compose build`.
   - Setelah berhasil, nyalakan seluruh stack: `docker compose up -d`.
3. **Trigger pipeline**
   - Buka Airflow UI di `http://localhost:8080`, aktifkan dan trigger DAG `poke_to_pg`.
4. **Jalankan dbt (opsional manual)**
   - `docker compose exec dbt-cli dbt run` untuk memverifikasi model.
5. **Monitoring**
   - Periksa tab Logs pada setiap task atau lihat berkas di `logs/dag_id=poke_to_pg/`.

## Alur Data Rinci

1. Task `extract_and_load` memanggil endpoint Pokemon (`pokemon`, `type`, `stat`).
2. Data disusun menjadi batch DataFrame lalu dimuat ke tabel staging di Postgres.
3. Task `dbt_run` menjalankan `dbt run --profiles-dir .` di folder `dbt/`, memakai profile `pokemon_etl`.
4. SQL pada `dbt/models/dim/{dim_pokemon,dim_stat,dim_type}.sql` serta `dbt/models/fact/{fact_pokemon_stat,fact_pokemon_type}.sql` memproduksi mart final.
5. Hasil dapat diekspor atau dikonsumsi downstream.

## Observabilitas

- Gunakan tab Graph/Log Airflow untuk mengecek setiap task pada DAG `poke_to_pg`.
- Log mentah juga tersimpan di `logs/dag_id=poke_to_pg/` jika perlu ditelusuri manual.

## Pengembangan Lanjutan

- **Data quality tooling**: sambungkan ke Great Expectations/Elementary untuk validasi schema, null check, hingga distribusi nilai.
- **Integrasi warehouse eksternal**: re-route output dbt ke warehouse seperti BigQuery/Snowflake menggunakan adaptor/respective profiles.
- **Automasi scheduling**: aktifkan jadwal periodik DAG dan tambahkan notifikasi Slack/Email untuk keberhasilan/gagal.
- **Observasi metric**: pasangkan Airflow metrics ke Prometheus/Grafana guna memantau durasi task dan volume data.

Selamat membangun pipeline Pokemon favorit Anda! 🎯
