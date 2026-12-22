-- =====================================================================
-- Kelompok 4 - Data Warehouse Penjualan Minimarket Jabodetabek
-- Skema bintang (star schema): 1 tabel fakta + 3 dimensi
--
-- GRAIN fact_penjualan : satu baris = satu produk (SKU) dalam satu transaksi
-- UKURAN (measure)     : qty (jumlah unit), nilai (qty x harga_satuan, rupiah)
-- DIMENSI              : dim_waktu, dim_produk, dim_toko
--
-- Skrip ini aman dijalankan berulang (IF NOT EXISTS).
-- =====================================================================

-- ---------------------------------------------------------------------
-- Area staging: tempat CSV mentah dimuat apa adanya (semua kolom TEXT)
-- sebelum dirapikan. Dikosongkan (TRUNCATE) di awal setiap ETL.
-- ---------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.stg_penjualan (
    id_transaksi  TEXT,
    tanggal       TEXT,
    id_toko       TEXT,
    sku           TEXT,
    qty           TEXT,
    harga_satuan  TEXT,
    nama_file     TEXT,
    no_baris      BIGSERIAL
);

CREATE TABLE IF NOT EXISTS staging.stg_toko (
    id_toko   TEXT,
    nama_toko TEXT,
    kota      TEXT,
    wilayah   TEXT
);

CREATE TABLE IF NOT EXISTS staging.stg_produk (
    sku         TEXT,
    nama_produk TEXT,
    kategori    TEXT,
    harga       TEXT
);

-- Konversi teks -> tanggal yang tidak error bila formatnya salah
CREATE OR REPLACE FUNCTION staging.coba_tanggal(t TEXT) RETURNS DATE
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF t IS NULL OR t !~ '^\s*\d{4}-\d{2}-\d{2}\s*$' THEN
        RETURN NULL;
    END IF;
    RETURN btrim(t)::DATE;
EXCEPTION WHEN others THEN
    RETURN NULL;
END $$;

-- ---------------------------------------------------------------------
-- DIMENSI WAKTU  (hierarki: tahun > kuartal > bulan > tanggal)
-- id_waktu = YYYYMMDD (smart key, mudah dibaca)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_waktu (
    id_waktu     INTEGER PRIMARY KEY,
    tanggal      DATE        NOT NULL UNIQUE,
    hari         SMALLINT    NOT NULL,          -- 1..31
    nama_hari    VARCHAR(10) NOT NULL,
    akhir_pekan  BOOLEAN     NOT NULL,
    bulan        SMALLINT    NOT NULL,          -- 1..12
    nama_bulan   VARCHAR(10) NOT NULL,
    kuartal      SMALLINT    NOT NULL,          -- 1..4
    tahun        SMALLINT    NOT NULL
);

-- ---------------------------------------------------------------------
-- DIMENSI PRODUK (hierarki: kategori > SKU)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_produk (
    id_produk    SERIAL PRIMARY KEY,            -- surrogate key
    sku          VARCHAR(20)  NOT NULL UNIQUE,  -- natural key dari sumber
    nama_produk  VARCHAR(100) NOT NULL,
    kategori     VARCHAR(50)  NOT NULL,
    harga_daftar NUMERIC(12,2)
);

-- ---------------------------------------------------------------------
-- DIMENSI TOKO (hierarki: wilayah > kota > toko)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_toko (
    id_toko    SERIAL PRIMARY KEY,              -- surrogate key
    kode_toko  VARCHAR(10)  NOT NULL UNIQUE,    -- natural key dari sumber (T01..T20)
    nama_toko  VARCHAR(100) NOT NULL,
    kota       VARCHAR(50)  NOT NULL,
    wilayah    VARCHAR(50)  NOT NULL
);

-- ---------------------------------------------------------------------
-- TABEL FAKTA
-- id_transaksi disimpan sebagai degenerate dimension.
-- UNIQUE (id_transaksi, id_produk) menjamin grain dan membuat ETL
-- idempoten: baris yang sudah ada tidak akan dimasukkan lagi.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_penjualan (
    id_penjualan  BIGSERIAL PRIMARY KEY,
    id_transaksi  VARCHAR(40)   NOT NULL,
    id_waktu      INTEGER       NOT NULL REFERENCES dim_waktu(id_waktu),
    id_produk     INTEGER       NOT NULL REFERENCES dim_produk(id_produk),
    id_toko       INTEGER       NOT NULL REFERENCES dim_toko(id_toko),
    qty           INTEGER       NOT NULL CHECK (qty > 0),
    harga_satuan  NUMERIC(12,2) NOT NULL CHECK (harga_satuan > 0),
    nilai         NUMERIC(14,2) NOT NULL,       -- qty x harga_satuan
    nama_file     VARCHAR(60)   NOT NULL,       -- lineage: asal file CSV
    dimuat_pada   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT uq_fact_grain UNIQUE (id_transaksi, id_produk)
);

CREATE INDEX IF NOT EXISTS ix_fact_waktu  ON fact_penjualan(id_waktu);
CREATE INDEX IF NOT EXISTS ix_fact_produk ON fact_penjualan(id_produk);
CREATE INDEX IF NOT EXISTS ix_fact_toko   ON fact_penjualan(id_toko);

-- ---------------------------------------------------------------------
-- Metadata ETL
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl_run (
    id_run        SERIAL PRIMARY KEY,
    mulai         TIMESTAMPTZ NOT NULL DEFAULT now(),
    selesai       TIMESTAMPTZ,
    mode          VARCHAR(20) NOT NULL,         -- 'baru' atau 'ulang_semua'
    jumlah_file   INTEGER DEFAULT 0,
    baris_dibaca  INTEGER DEFAULT 0,
    baris_baru    INTEGER DEFAULT 0,
    baris_duplikat INTEGER DEFAULT 0,
    baris_ditolak INTEGER DEFAULT 0,
    fakta_sebelum BIGINT,
    fakta_sesudah BIGINT,
    status        VARCHAR(10) DEFAULT 'JALAN',
    pesan         TEXT
);

CREATE TABLE IF NOT EXISTS etl_file_log (
    id            SERIAL PRIMARY KEY,
    id_run        INTEGER REFERENCES etl_run(id_run) ON DELETE CASCADE,
    nama_file     VARCHAR(60) NOT NULL,
    checksum_md5  CHAR(32)    NOT NULL,
    baris_dibaca  INTEGER NOT NULL,
    baris_baru    INTEGER NOT NULL,
    baris_duplikat INTEGER NOT NULL,
    baris_ditolak INTEGER NOT NULL,
    dimuat_pada   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_file_log_nama ON etl_file_log(nama_file, checksum_md5);

CREATE TABLE IF NOT EXISTS etl_reject (
    id            SERIAL PRIMARY KEY,
    id_run        INTEGER REFERENCES etl_run(id_run) ON DELETE CASCADE,
    nama_file     VARCHAR(60),
    id_transaksi  TEXT,
    tanggal       TEXT,
    id_toko       TEXT,
    sku           TEXT,
    qty           TEXT,
    harga_satuan  TEXT,
    alasan        VARCHAR(60)
);

-- ---------------------------------------------------------------------
-- View bantu untuk analisis (fakta sudah di-join ke semua dimensi)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW v_penjualan AS
SELECT f.id_transaksi, f.qty, f.harga_satuan, f.nilai,
       w.tanggal, w.bulan, w.nama_bulan, w.kuartal, w.tahun, w.akhir_pekan,
       p.sku, p.nama_produk, p.kategori,
       t.kode_toko, t.nama_toko, t.kota, t.wilayah
FROM fact_penjualan f
JOIN dim_waktu  w ON w.id_waktu  = f.id_waktu
JOIN dim_produk p ON p.id_produk = f.id_produk
JOIN dim_toko   t ON t.id_toko   = f.id_toko;
