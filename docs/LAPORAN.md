# Laporan Mini Project Basis Data
## Data Warehouse Penjualan Minimarket Jabodetabek (Kelompok 4)

**Anggota kelompok:** *(isi nama dan NIM 4 sampai 5 anggota)*

| No | Nama | NIM |
|---|---|---|
| 1 | | |
| 2 | | |
| 3 | | |
| 4 | | |
| 5 | | |

---

## 1. Latar Belakang Kasus

Sebuah jaringan minimarket memiliki 20 toko di Jabodetabek yang tersebar di tiga wilayah: DKI Jakarta,
Jawa Barat (Bogor, Depok, Bekasi), dan Banten (Tangerang, Tangerang Selatan). Setiap hari tiap toko mengirim
data penjualan dalam bentuk file CSV.

Manajer ingin menjawab pertanyaan seperti "kategori apa yang paling laku?", "wilayah dan toko mana yang
penjualannya paling besar?", dan "bagaimana penjualan berubah dari bulan ke bulan?". Pertanyaan ini sulit
dijawab langsung dari tumpukan file transaksi mentah. Karena itu data dikumpulkan ke sebuah **data warehouse
(DW)**, yaitu database terpisah yang strukturnya disiapkan khusus untuk analisis, lalu disajikan dalam
dashboard OLAP.

## 2. Rancangan

### 2.1 Arsitektur

```mermaid
flowchart LR
    subgraph Sumber["Sumber data (file CSV)"]
        M[master/toko.csv<br>master/produk.csv]
        I[incoming/penjualan_YYYYMMDD.csv<br>365 file]
        N[next/penjualan_2026010x.csv<br>antrian hari berikutnya]
    end
    subgraph ETL["ETL Python + SQL (app/etl.py)"]
        E[Extract<br>COPY ke staging] --> T[Transform<br>validasi, rapikan, hitung nilai] --> L[Load<br>dimensi + fakta]
    end
    subgraph DW["Data warehouse (PostgreSQL, container k4_dw_db)"]
        S[(staging.*)]
        F[(fact_penjualan<br>dim_waktu, dim_produk, dim_toko)]
        G[(etl_run, etl_file_log,<br>etl_reject)]
    end
    W[Dashboard Flask<br>roll-up, drill-down, slice, pivot]
    M --> E
    I --> E
    N -. tombol 'hari berikutnya' .-> I
    E --> S
    L --> F
    L --> G
    F --> W
```

Sumber data (file CSV di folder `data/source`) dan data warehouse (database PostgreSQL di container
tersendiri) berada di tempat terpisah. Aplikasi dijalankan dengan Docker Compose (service `dw-db` dan `app`).

### 2.2 Skema bintang

```mermaid
erDiagram
    dim_waktu ||--o{ fact_penjualan : id_waktu
    dim_produk ||--o{ fact_penjualan : id_produk
    dim_toko ||--o{ fact_penjualan : id_toko
    fact_penjualan {
        bigint id_penjualan PK
        varchar id_transaksi "degenerate dimension"
        int id_waktu FK
        int id_produk FK
        int id_toko FK
        int qty "ukuran"
        numeric harga_satuan
        numeric nilai "ukuran = qty x harga_satuan"
        varchar nama_file "lineage"
    }
    dim_waktu {
        int id_waktu PK "YYYYMMDD"
        date tanggal
        smallint hari
        varchar nama_hari
        boolean akhir_pekan
        smallint bulan
        varchar nama_bulan
        smallint kuartal
        smallint tahun
    }
    dim_produk {
        int id_produk PK "surrogate key"
        varchar sku "natural key"
        varchar nama_produk
        varchar kategori
        numeric harga_daftar
    }
    dim_toko {
        int id_toko PK "surrogate key"
        varchar kode_toko "natural key"
        varchar nama_toko
        varchar kota
        varchar wilayah
    }
```

| Unsur | Keterangan |
|---|---|
| **Grain** | Satu baris `fact_penjualan` = **satu produk (SKU) dalam satu transaksi**. Dijaga dengan constraint `UNIQUE (id_transaksi, id_produk)`. |
| **Ukuran** | `qty` (unit terjual, aditif) dan `nilai` (qty × harga_satuan dalam rupiah, aditif). `harga_satuan` disimpan sebagai atribut pendukung karena bisa berbeda dari harga daftar saat ada promo. |
| **Dimensi waktu** | Hierarki tanggal → bulan → kuartal → tahun. Kunci `id_waktu` berbentuk YYYYMMDD. |
| **Dimensi produk** | Hierarki SKU → kategori (8 kategori, 25 SKU per kategori). |
| **Dimensi toko** | Hierarki toko → kota → wilayah (3 wilayah, 10 kota, 20 toko). |
| **Degenerate dimension** | `id_transaksi` disimpan di tabel fakta karena tidak punya atribut lain. Kolom ini dipakai untuk menghitung jumlah transaksi dan menjaga keunikan grain. |

Ukuran tabel setelah data awal dimuat:

| Tabel | Jumlah baris | Ukuran di disk |
|---|---|---|
| fact_penjualan | 50.000 | 11 MB (termasuk indeks) |
| dim_waktu | 365 | 80 kB |
| dim_produk | 200 | 80 kB |
| dim_toko | 20 | 40 kB |

### 2.3 Proses ETL

| Tahap | Yang dilakukan |
|---|---|
| Extract | File `toko.csv`, `produk.csv`, dan file `penjualan_*.csv` yang belum pernah dimuat disalin apa adanya ke tabel `staging.*` (semua kolom TEXT) memakai `COPY`. Header file diperiksa dulu. |
| Transform | Trim spasi, SKU dan kode toko dijadikan huruf besar, tanggal/qty/harga divalidasi (`qty > 0`, harga > 0, tanggal sah), toko dan SKU harus ada di dimensi, `nilai = qty × harga_satuan` dihitung, duplikat (id_transaksi, SKU) dalam satu batch dibuang, natural key dipetakan ke surrogate key. Baris yang gagal masuk `etl_reject` beserta alasannya. |
| Load | `dim_toko` dan `dim_produk` di-upsert (SCD tipe 1), tanggal baru ditambahkan ke `dim_waktu`, baris valid dimasukkan ke `fact_penjualan` dengan `ON CONFLICT DO NOTHING`. Statistik dicatat di `etl_run` dan `etl_file_log`. |

**ETL dapat dijalankan ulang tanpa menggandakan data** karena dua lapis pengaman:

1. `etl_file_log` menyimpan nama file dan checksum MD5. File yang sama tidak diproses lagi.
2. Walaupun file diproses ulang secara paksa, constraint `UNIQUE (id_transaksi, id_produk)` dan
   `ON CONFLICT DO NOTHING` menolak baris yang sudah ada. Lapis kedua ini juga melindungi data bila sebuah
   file dikirim ulang dengan nama berbeda.

Seluruh proses ETL berjalan dalam satu transaksi database. Bila terjadi kesalahan, semua perubahan dibatalkan
dan `etl_run` mencatat status GAGAL beserta pesannya.

### 2.4 Analisis OLAP di dashboard

| Analisis | Implementasi |
|---|---|
| Roll-up SKU → kategori | Halaman Roll-up: tingkat SKU (`GROUP BY sku`), naik ke kategori (`GROUP BY kategori`), lalu total. Tab "ROLLUP SQL" memakai `GROUP BY ROLLUP (kategori, sku)` untuk subtotal dalam satu query. |
| Drill-down wilayah → kota → toko | Halaman Drill-down: klik wilayah untuk menampilkan kota (`WHERE wilayah = ? GROUP BY kota`), klik kota untuk menampilkan toko. Jejak navigasi untuk naik kembali. |
| Slice satu kuartal | Halaman Slice: `WHERE tahun = ? AND kuartal = ?`, ditampilkan per kategori, per bulan, per wilayah, dan 10 SKU terlaris. Bila wilayah juga dipilih menjadi dice. |
| Pivot bulan × kategori | Halaman Pivot: agregat bersyarat `sum(nilai) FILTER (WHERE kategori = ...)` untuk tiap kategori sehingga kategori menjadi kolom. Tombol tukar sumbu menjadikan bulan sebagai kolom. Ukuran bisa nilai atau qty. |

## 3. Hasil Uji Demo Wajib

*(Tambahkan tangkapan layar dashboard untuk tiap langkah.)*

| No | Demo | Langkah | Hasil |
|---|---|---|---|
| 1 | Jalankan ETL dari CSV | DW kosong, tekan **Jalankan ETL** | 365 file diproses, 50.000 baris dibaca, 50.000 baris baru, 0 ditolak. `fact_penjualan` 0 → 50.000. `dim_waktu` 365, `dim_produk` 200, `dim_toko` 20 baris. |
| 2a | ETL dua kali | Tekan **Jalankan ETL** lagi | 0 file baru (semua tercatat di `etl_file_log`). Fakta tetap 50.000. |
| 2b | ETL ulang paksa | Tekan **Jalankan ulang semua file** | 365 file dan 50.000 baris dibaca ulang, 0 baris baru, 50.000 duplikat dilewati. Fakta tetap 50.000. |
| 3 | CSV hari berikutnya | Tekan **Muat CSV hari berikutnya** | `penjualan_20260101.csv` dimuat: 181 baris dibaca, 177 baru, 1 duplikat, 3 ditolak (toko T99 tidak dikenal, SKU-9999 tidak dikenal, qty 0). Fakta 50.000 → 50.177. Dashboard berubah: bulan Januari 2026 muncul di grafik tren dan pivot, Kuartal 1 2026 tersedia di slice. |

Ringkasan isi data warehouse setelah data awal (tahun 2025):

| Ukuran | Nilai |
|---|---|
| Baris fakta | 50.000 |
| Transaksi | 18.402 |
| Unit terjual | 106.171 |
| Total nilai penjualan | Rp 1.474.893.000 |

Contoh hasil analisis:

- **Roll-up ke kategori:** Makanan Ringan (Rp 271,8 juta) dan Kebutuhan Rumah (Rp 267,7 juta) menjadi kategori
  dengan nilai terbesar; Bumbu Dapur (Rp 130,7 juta) terkecil.
- **Drill-down wilayah:** DKI Jakarta Rp 609,9 juta (8 toko), Jawa Barat Rp 479,2 juta (7 toko),
  Banten Rp 385,7 juta (5 toko).
- **Slice per kuartal:** Q1 Rp 367,0 juta, Q2 Rp 349,0 juta, Q3 Rp 379,4 juta, Q4 Rp 379,5 juta.
- **Pivot bulan × kategori:** terlihat lonjakan kategori Roti & Kue dan Bumbu Dapur pada Maret (Lebaran)
  (Roti & Kue Rp 24,3 juta di Maret dan Rp 21,7 juta di Desember, dibanding sekitar Rp 14 juta di bulan biasa),
  serta kenaikan Minuman pada Juli dan Agustus (sekitar Rp 14 juta, dibanding Rp 8 sampai 10 juta di awal tahun).

## 4. Sumber Data

Seluruh data **sintetik**, dibuat oleh skrip `generator/generate_data.py` dengan seed tetap (`20250404`)
sehingga hasilnya selalu sama. Tidak ada data pribadi. Nama toko memakai pola "Mini Mart {kota} {nomor}" dan
nama produk generik tanpa merek dagang.

| File | Isi |
|---|---|
| `master/toko.csv` | 20 toko: id_toko, nama_toko, kota, wilayah |
| `master/produk.csv` | 200 produk dalam 8 kategori: sku, nama_produk, kategori, harga |
| `incoming/penjualan_YYYYMMDD.csv` | 365 file (1 Januari sampai 31 Desember 2025), total tepat 50.000 baris |
| `next/penjualan_YYYYMMDD.csv` | 7 file (1 sampai 7 Januari 2026) untuk demo data baru, file pertama berisi 4 baris kotor yang disengaja |

Pola yang disimulasikan: 1 sampai 6 item per transaksi, akhir pekan dan tanggal gajian lebih ramai, promo
diskon acak 10 sampai 20%, kenaikan kategori tertentu pada bulan Lebaran (Maret 2025), musim kemarau
(Juli sampai September), dan libur akhir tahun (Desember).

## 5. Pembagian Kerja

*(Isi sesuai pembagian kerja sebenarnya. Contoh pembagian:)*

| Anggota | Tugas |
|---|---|
| Anggota 1 | Rancangan skema bintang, `sql/01_schema.sql` |
| Anggota 2 | Generator data CSV |
| Anggota 3 | Proses ETL (`app/etl.py`) |
| Anggota 4 | Dashboard OLAP (`app/app.py`, template) |
| Anggota 5 | Docker Compose, README, laporan, pengujian demo |

## 6. Penggunaan Alat Bantu

| Alat | Penggunaan |
|---|---|
| Claude (Anthropic), asisten AI | Membantu menyusun kerangka kode (generator data, ETL, dashboard Flask, Docker Compose), README, dan draf laporan ini. Kode telah dijalankan dan diuji oleh kelompok. *(Sesuaikan dengan penggunaan sebenarnya.)* |
| Docker, PostgreSQL 16, Python 3.12, Flask, psycopg 3 | Platform dan pustaka aplikasi |

## 7. Kesimpulan

Data penjualan harian dari file CSV berhasil dikumpulkan ke data warehouse berskema bintang dengan grain satu
produk per transaksi. Proses ETL memvalidasi data, menolak baris kotor dengan alasan yang tercatat, dan aman
dijalankan berulang kali tanpa menggandakan data. Dashboard menyediakan empat analisis OLAP (roll-up,
drill-down, slice, pivot) yang langsung berubah ketika file CSV hari berikutnya dimuat.
