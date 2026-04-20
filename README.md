# Golang ETL Pipeline system

Aplikasi ini adalah implementasi sistem Backend Pipeline **ETL (Extract, Transform, Load)** berkinerja tinggi menggunakan arsitektur konkuren **Golang** (Goroutines & Channels) dan target **PostgreSQL** (menggunakan library `github.com/jackc/pgx/v5`).

Struktur proyek sudah disesuaikan dengan *Golang Standard Project Layout* (`cmd/` dan `internal/`), membuatnya siap dikembangkan (*production-ready*) untuk skala bisnis lebih lanjut.

---

## 🛠 Bisnis Proses & Alur Kerja (Workflow)

Sistem memecah beban pemrosesan data ribuan baris menjadi tiga fase yang berjalan secara Asinkronus dengan bantuan jembatan *Go Channels*:

### 1. Extract (`internal/extract/extractor.go`)
- **Tugas:** Menarik membaca data dari berbagai sumber target (misalnya: file CSV, respon JSON dari API REST, atau bahkan database *legacy*).
- **Proses Bisnis (Saat ini):** Aplikasi ini sekarang berstatus *Demo-Mode* menggunakan generator *Dummy Hardcoded*. Entitas mock mengekstrak simulasi rekaman **"Transaction"** (mencakup data sukses dan data rekayasa rusak dengan `Amount = 0` / Negatif).
- **Alir:** Berjalan secara mandiri pada Goroutine pertama, setiap data yang berhasil diesktrak akan didorong ke dalam Channel antrean (`extractChan`).

### 2. Transform (`internal/transform/transformer.go`)
- **Tugas:** Melakukan pembersihan data (*Cleansing*), standarisasi format, dan validasi validitas rekaman.
- **Workflow (Worker Pool):** Menerapkan pola **Worker Pool**. Fase ini melepas kumpulan *Virtual Workers* (contoh: 10 Goroutines) yang *standby* membaca `extractChan`.
- **Fail-safe Logic:** Apabila rekaman tidak lolos validasi (contoh: `Amount` tidak valid), sistem akan menolak rekaman tersebut dan hanya mengeluarkan respon error berupa bentuk Log, tanpa mematikan sisa proses (`Fail-Safe`). Data yang *Valid* lalu masuk tahap normalisasi (misal: *uppercase* dan membersihkan spasi) kemudian disuntikkan ke dalam `transformChan` target.

### 3. Load (`internal/load/loader.go`)
- **Tugas:** Menulis (*Insert*) beribu-ribu / jutaan rekaman bersih secara aman ke Database Target.
- **Workflow (Batch Upsert):** Untuk menghindari *Memory Leak*, data disedot dari `transformChan`, lalu dikoleksi sementara (*Batching*). Ketika mencapai kuota *Batch* limit (misal 1000 item), sistem mengirimkan `pgx.Batch` Upsert (`INSERT ... ON CONFLICT .. DO UPDATE`) ke PostgreSQL dalam _single round trip_. Setelah paket dieksekusi, memori RAM akan dibersihkan kembali (*flushed*).

---

## 🚀 Cara Setup dan Menjalankan Service

### Prasyarat (Prerequisites)
Pastikan Anda sudah menginstal hal-hal berikut pada Local Machine / Server Anda:
1. **Golang** (Versi v1.25.0 atau terbaru).
2. **PostgreSQL** Server (aktif berjalan pada port default 5432).

### Langkah 1: Persiapan Database Target (PostgreSQL)

Karena ini menggunakan *Upsert*, kita harus membangun skema databasenya dulu:
1. Buka antarmuka Terminal SQL Anda (seperti `psql`, `pgAdmin`, atau TablePlus).
2. Buat database baru bernama `etl_db` dan buka database tersebut:
   ```sql
   CREATE DATABASE etl_db;
   \c etl_db;
   ```
3. Salin dan jalankan skema DDL yang terdapat pada lampiran file `schema.sql` di root proyek Anda untuk mengeksekusi pembuatan tabel `transactions` yang menjadi destinasi utama:
   ```sql
   CREATE TABLE IF NOT EXISTS transactions (
       id VARCHAR(50) PRIMARY KEY,
       user_id INT NOT NULL,
       amount DECIMAL(15, 2) NOT NULL,
       status VARCHAR(20) NOT NULL,
       created_at TIMESTAMP NOT NULL,
       processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
   );
   ```

### Langkah 2: Konfigurasi Lingkungan (`.env`)

Atur kredensial *Environment Variable* agar aplikasi Golang dapat berkomunikasi dengan Postgres Anda.
Buka atau buat file bernama `.env` di folder *root* proyek, dan isikan format konfigurasi *Data Source Name* (DSN) berikut:

```env
# Format: postgres://<username>:<password>@<host>:<port>/<dbname>
DATABASE_URL=postgres://postgres:password@localhost:5432/etl_db?sslmode=disable
```
*(Ganti kata sandi atau *username* sesuai dengan mandat server PostgreSQL di komputer Anda).*

### Langkah 3: Eksekusi Pipeline

1. Buka Terminal/PowerShell Anda pada *root folder* proyek ini (`d:\ruang belakang\lab\Golang ETL\`).
2. Tarik paket dependensi `pgx` dan kompilasi *Go Modules*:
   ```bash
   go mod tidy
   ```
3. Mulai servis ETL:
   ```bash
   go run cmd/main.go
   ```

**🌟 Catatan Pengujian (Dry-Run)**: Apabila Anda menjalankan `go run main.go` **sebelum** Database PostgreSql dinyalakan, aplikasi ini dirancang pintar untuk membuang peringatan kecil (`Failed to connect`) lalu secara luwes beralih mode mengeksekusi secara **Dry-Run**. Output transformasi murninya (karena ini *Demo*) akan diprint interaktif langsung ke layar terminal tanpa melakukan eksekusi jaringan, sehingga Pipeline tetap bisa ditinjau kapan pun!
