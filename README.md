# Kelompok 4: Data Warehouse Penjualan Minimarket Jabodetabek

Mini project Basis Data, topik **Data Warehouse**. Skenario 4: jaringan 20 minimarket di Jabodetabek
mengirim data penjualan harian dalam bentuk file CSV. Data dimuat lewat proses **ETL** ke data warehouse
berskema bintang, lalu dianalisis di dashboard web dengan operasi OLAP **roll-up, drill-down, slice, dan pivot**.

| Komponen | Isi |
|---|---|
| Sumber data | File CSV di folder `data/source/` (master toko & produk + 1 file per hari) |
| Data warehouse | PostgreSQL 16 (container `k4_dw_db`, database `dw_minimarket`), terpisah dari sumber |
| ETL | Python + SQL (`app/etl.py`), idempoten |
| Dashboard | Flask (`app/app.py`), http://localhost:5000 |
| Data | 20 toko, 200 produk, 12 bulan (1 Jan sampai 31 Des 2025), 50.000 baris penjualan, ditambah 7 file "hari berikutnya" (1 sampai 7 Jan 2026) |

## Skema bintang

- **Grain `fact_penjualan`:** satu baris = satu produk (SKU) dalam satu transaksi.
- **Ukuran (measure):** `qty` (unit terjual) dan `nilai` (= qty × harga_satuan, rupiah).
- **Dimensi:** `dim_waktu` (tanggal > bulan > kuartal > tahun), `dim_produk` (SKU > kategori),
  `dim_toko` (toko > kota > wilayah).

```
                 dim_waktu                     dim_produk
            (id_waktu, tanggal, bulan,     (id_produk, sku, nama_produk,
             kuartal, tahun, ...)            kategori, harga_daftar)
                      \                         /
                       \                       /
                        fact_penjualan
         (id_transaksi, id_waktu, id_produk, id_toko, qty, harga_satuan, nilai)
                              |
                          dim_toko
               (id_toko, kode_toko, nama_toko, kota, wilayah)
```

Definisi lengkap ada di `sql/01_schema.sql`.

## Struktur folder

```
kelompok4-dw-minimarket/
├── docker-compose.yml        # 2 service: dw-db (PostgreSQL) dan app (Flask)
├── Dockerfile
├── requirements.txt
├── sql/01_schema.sql         # skema DW: staging, dimensi, fakta, tabel log ETL, view
├── generator/generate_data.py# pembuat data sintetik CSV (seed tetap)
├── app/
│   ├── etl.py                # proses ETL (juga bisa dijalankan dari terminal)
│   ├── app.py                # dashboard web
│   ├── db.py
│   ├── templates/  static/
└── data/source/              # SUMBER DATA (CSV), terpisah dari DW
    ├── master/toko.csv, produk.csv
    ├── incoming/penjualan_20250101.csv ... penjualan_20251231.csv   (365 file)
    └── next/penjualan_20260101.csv ... penjualan_20260107.csv       (antrian demo)
```

Format CSV penjualan: `id_transaksi,tanggal,id_toko,sku,qty,harga_satuan`.

## Cara menjalankan

### A. Docker Compose (disarankan)

Syarat: Docker Desktop menyala.

```bash
docker compose up -d --build
```

Buka **http://localhost:5000** lalu tekan **Jalankan ETL**. Untuk mematikan: `docker compose down`
(tambahkan `-v` untuk menghapus isi DW juga).

### B. Instalasi lokal (tanpa Docker untuk aplikasi)

Syarat: Python 3.10+ dan PostgreSQL. Buat database kosong, lalu:

```bash
pip install -r requirements.txt
# sesuaikan URL koneksi (default: postgresql://dw_user:dw_pass@localhost:5433/dw_minimarket)
set DATABASE_URL=postgresql://USER:PASS@localhost:5432/dw_minimarket      # Windows CMD
# export DATABASE_URL=...                                                 # Linux/macOS
python app/app.py
```

Skema dibuat otomatis saat aplikasi atau ETL pertama kali jalan.

## Akun dan koneksi demo

Aplikasi web tidak memakai login. Koneksi database untuk pemeriksaan langsung (misalnya dengan DBeaver/pgAdmin):

| Host | Port | Database | User | Password |
|---|---|---|---|---|
| localhost | 5433 | dw_minimarket | dw_user | dw_pass |

Atau lewat terminal: `docker exec -it k4_dw_db psql -U dw_user -d dw_minimarket`

## Mengisi data awal

Data CSV sudah tersedia di `data/source/`. Untuk membuatnya ulang (hasil selalu sama karena seed tetap):

```bash
python generator/generate_data.py
```

Data dimuat ke DW lewat tombol **Jalankan ETL** di dashboard, atau dari terminal:

```bash
python app/etl.py               # muat file yang belum pernah dimuat
python app/etl.py --ulang       # proses ulang SEMUA file (uji idempoten)
python app/etl.py --berikutnya  # muat 1 file hari berikutnya
python app/etl.py --reset       # kosongkan DW dan kembalikan antrian (latihan demo)
# lewat Docker:  docker compose exec app python app/etl.py
```

## Cara kerja ETL

1. **Extract.** Master `toko.csv` dan `produk.csv`, lalu tiap file `penjualan_*.csv`, disalin apa adanya ke tabel
   `staging.*` (semua kolom teks) dengan `COPY`. Header file diperiksa lebih dulu.
2. **Transform.** Teks dirapikan (trim, SKU huruf besar), tanggal/qty/harga divalidasi, toko dan SKU harus
   ada di dimensi, `nilai = qty × harga_satuan` dihitung, duplikat dalam satu batch dibuang, dan natural key
   (`T01`, `SKU-0001`) dipetakan ke surrogate key. Baris yang gagal dicatat di `etl_reject` beserta alasannya.
3. **Load.** `dim_toko` dan `dim_produk` di-upsert (SCD tipe 1), tanggal baru masuk ke `dim_waktu`,
   lalu baris valid masuk ke `fact_penjualan`.

**Mengapa ETL tidak menggandakan data** (dua lapis pengaman):

- `etl_file_log` menyimpan nama file + checksum MD5. File yang sudah pernah dimuat dilewati.
- `fact_penjualan` punya `UNIQUE (id_transaksi, id_produk)` (sesuai grain). Insert memakai
  `ON CONFLICT DO NOTHING`, jadi walaupun semua file diproses ulang paksa, baris yang sudah ada tidak masuk lagi.

## Skrip demo wajib

Mulai dari DW kosong (tombol **Reset DW** atau `python app/etl.py --reset`).

1. **Jalankan ETL dari CSV.** Tekan **▶ Jalankan ETL**. Hasil: 365 file, 50.000 baris baru, fakta 0 → 50.000.
2. **ETL dua kali tidak berlipat.**
   - Tekan **▶ Jalankan ETL** lagi. Hasil: 0 file baru, fakta tetap 50.000.
   - Tekan **⟳ Jalankan ulang semua file**. 365 file dibaca ulang, 50.000 baris dikenali sebagai duplikat,
     **0 baris baru**, fakta tetap 50.000.
   - Bukti langsung di DB: `SELECT count(*) FROM fact_penjualan;`
3. **Muat CSV hari berikutnya.** Tekan **＋ Muat CSV hari berikutnya**. File `penjualan_20260101.csv` dipindah dari
   `next/` ke `incoming/` lalu dimuat: 177 baris baru, 1 duplikat, 3 ditolak (toko T99 tidak dikenal, SKU-9999 tidak
   dikenal, qty 0; baris kotor ini sengaja disisipkan untuk menunjukkan tahap Transform). Fakta 50.000 → 50.177.
   Dashboard berubah: muncul batang oranye Januari 2026 di grafik tren, kolom 2026-01 di pivot, dan Kuartal 1 2026 di slice.
   Detail baris yang ditolak ada di halaman **Log ETL**.

## Analisis OLAP di dashboard

| Halaman | Operasi | Isi |
|---|---|---|
| Roll-up | SKU → kategori → semua | Tab untuk naik tingkat; tab "ROLLUP SQL" menampilkan subtotal kategori dan total dengan `GROUP BY ROLLUP` |
| Drill-down | wilayah → kota → toko | Klik nama wilayah, lalu kota; jejak navigasi untuk naik kembali |
| Slice | satu kuartal | Pilih tahun dan kuartal; pilih wilayah juga untuk dice |
| Pivot | bulan × kategori | Ukuran nilai/qty, filter tahun, tombol tukar sumbu (kategori × bulan) |

Setiap halaman punya bagian **"Lihat query SQL"** yang menampilkan query yang dijalankan ke DW.

## Data

Semua data sintetik, dibuat oleh `generator/generate_data.py` (seed `20250404`). Nama toko dan produk generik
tanpa merek dagang, dan tidak ada data pribadi. Pola musiman disimulasikan: Maret naik (Lebaran 2025),
Juli sampai September minuman naik, Desember naik (libur akhir tahun), dan akhir pekan lebih ramai.
