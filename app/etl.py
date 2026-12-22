"""
ETL Kelompok 4: CSV penjualan minimarket  ->  data warehouse (skema bintang).

  EXTRACT   : baca file CSV dari folder sumber (data/source) dan salin apa adanya
              ke tabel staging (semua kolom TEXT) dengan COPY.
  TRANSFORM : rapikan teks (trim, huruf besar SKU), validasi (tanggal, qty, harga,
              toko & SKU harus dikenal), hitung nilai = qty x harga_satuan,
              buang duplikat di dalam batch, petakan natural key -> surrogate key.
  LOAD      : isi dim_toko & dim_produk (upsert), dim_waktu (tanggal baru),
              lalu fact_penjualan dengan ON CONFLICT DO NOTHING.

Idempoten (bisa dijalankan ulang tanpa menggandakan data) karena dua lapis:
  1. etl_file_log mencatat nama file + checksum MD5 -> file yang sudah dimuat dilewati.
  2. UNIQUE (id_transaksi, id_produk) di fact_penjualan + ON CONFLICT DO NOTHING ->
     walaupun file dimuat ulang paksa (mode "ulang_semua"), baris yang sudah ada
     tidak masuk lagi.

Pemakaian dari terminal:
  python app/etl.py              # muat file baru saja
  python app/etl.py --ulang      # paksa proses ulang semua file (uji idempoten)
  python app/etl.py --berikutnya # pindahkan 1 file "hari berikutnya" lalu ETL
"""
import argparse
import csv
import hashlib
import shutil
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from db import SOURCE_DIR, connect, init_schema  # noqa: E402

KOLOM_PENJUALAN = ["id_transaksi", "tanggal", "id_toko", "sku", "qty", "harga_satuan"]
KOLOM_TOKO = ["id_toko", "nama_toko", "kota", "wilayah"]
KOLOM_PRODUK = ["sku", "nama_produk", "kategori", "harga"]

INCOMING = lambda: SOURCE_DIR / "incoming"   # noqa: E731
NEXT = lambda: SOURCE_DIR / "next"           # noqa: E731
MASTER = lambda: SOURCE_DIR / "master"       # noqa: E731

# File dengan tanggal setelah batas ini dianggap file "hari berikutnya" (untuk reset demo)
BATAS_DATA_AWAL = "20251231"


# ---------------------------------------------------------------------------
# Utilitas
# ---------------------------------------------------------------------------
def md5_file(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def cek_header(path: Path, kolom):
    with open(path, newline="", encoding="utf-8-sig") as f:
        header = next(csv.reader(f), [])
    header = [h.strip().lower() for h in header]
    if header != kolom:
        raise ValueError(f"Header {path.name} tidak sesuai. Diharapkan {kolom}, didapat {header}")


def copy_csv(cur, path: Path, tabel: str, kolom):
    """EXTRACT: salin file CSV apa adanya ke tabel staging memakai COPY."""
    cek_header(path, kolom)
    sql = f"COPY {tabel} ({', '.join(kolom)}) FROM STDIN WITH (FORMAT csv, HEADER true)"
    with cur.copy(sql) as cp, open(path, "rb") as f:
        while data := f.read(1 << 16):
            cp.write(data)


def daftar_file_incoming():
    return sorted(INCOMING().glob("penjualan_*.csv"))


def daftar_file_next():
    return sorted(NEXT().glob("penjualan_*.csv"))


# ---------------------------------------------------------------------------
# Tahap dimensi master (toko & produk)
# ---------------------------------------------------------------------------
def muat_master(cur):
    cur.execute("TRUNCATE staging.stg_toko, staging.stg_produk")
    copy_csv(cur, MASTER() / "toko.csv", "staging.stg_toko", KOLOM_TOKO)
    copy_csv(cur, MASTER() / "produk.csv", "staging.stg_produk", KOLOM_PRODUK)

    # SCD tipe 1: bila atribut berubah di sumber, timpa nilai lama
    cur.execute("""
        INSERT INTO dim_toko (kode_toko, nama_toko, kota, wilayah)
        SELECT DISTINCT ON (upper(btrim(id_toko)))
               upper(btrim(id_toko)), btrim(nama_toko), btrim(kota), btrim(wilayah)
        FROM staging.stg_toko
        WHERE coalesce(btrim(id_toko), '') <> ''
        ORDER BY upper(btrim(id_toko))
        ON CONFLICT (kode_toko) DO UPDATE
           SET nama_toko = EXCLUDED.nama_toko,
               kota      = EXCLUDED.kota,
               wilayah   = EXCLUDED.wilayah
           WHERE (dim_toko.nama_toko, dim_toko.kota, dim_toko.wilayah)
                 IS DISTINCT FROM (EXCLUDED.nama_toko, EXCLUDED.kota, EXCLUDED.wilayah)
    """)
    toko = cur.rowcount
    cur.execute("""
        INSERT INTO dim_produk (sku, nama_produk, kategori, harga_daftar)
        SELECT DISTINCT ON (upper(btrim(sku)))
               upper(btrim(sku)), btrim(nama_produk), btrim(kategori),
               NULLIF(btrim(harga), '')::NUMERIC
        FROM staging.stg_produk
        WHERE coalesce(btrim(sku), '') <> ''
        ORDER BY upper(btrim(sku))
        ON CONFLICT (sku) DO UPDATE
           SET nama_produk  = EXCLUDED.nama_produk,
               kategori     = EXCLUDED.kategori,
               harga_daftar = EXCLUDED.harga_daftar
           WHERE (dim_produk.nama_produk, dim_produk.kategori, dim_produk.harga_daftar)
                 IS DISTINCT FROM (EXCLUDED.nama_produk, EXCLUDED.kategori, EXCLUDED.harga_daftar)
    """)
    produk = cur.rowcount
    return toko, produk


# ---------------------------------------------------------------------------
# ETL utama
# ---------------------------------------------------------------------------
def run_etl(mode="baru", hanya_file=None, log=print):
    """
    mode = 'baru'        -> hanya file yang belum pernah dimuat (nama + checksum)
    mode = 'ulang_semua' -> proses ulang semua file di incoming (uji idempoten)
    hanya_file           -> daftar nama file tertentu (dipakai fitur "hari berikutnya")
    """
    init_schema()
    with connect() as conn:
        cur = conn.cursor()
        fakta_sebelum = cur.execute("SELECT count(*) AS n FROM fact_penjualan").fetchone()["n"]
        id_run = cur.execute(
            "INSERT INTO etl_run (mode, fakta_sebelum) VALUES (%s, %s) RETURNING id_run",
            (mode, fakta_sebelum),
        ).fetchone()["id_run"]
        conn.commit()

        try:
            hasil = _proses(cur, id_run, mode, hanya_file, log)
            fakta_sesudah = cur.execute("SELECT count(*) AS n FROM fact_penjualan").fetchone()["n"]
            cur.execute("""
                UPDATE etl_run SET selesai = now(), status = 'SUKSES',
                       jumlah_file = %(jumlah_file)s, baris_dibaca = %(dibaca)s,
                       baris_baru = %(baru)s, baris_duplikat = %(duplikat)s,
                       baris_ditolak = %(ditolak)s, fakta_sesudah = %(sesudah)s,
                       pesan = %(pesan)s
                WHERE id_run = %(id)s
            """, {**hasil, "sesudah": fakta_sesudah, "id": id_run})
            conn.commit()
        except Exception as e:
            conn.rollback()
            cur.execute(
                "UPDATE etl_run SET selesai = now(), status = 'GAGAL', pesan = %s, "
                "fakta_sesudah = %s WHERE id_run = %s",
                (str(e)[:500], fakta_sebelum, id_run),
            )
            conn.commit()
            raise

    hasil.update(id_run=id_run, fakta_sebelum=fakta_sebelum, fakta_sesudah=fakta_sesudah)
    log(f"[ETL #{id_run}] selesai: {hasil['jumlah_file']} file, {hasil['dibaca']} dibaca, "
        f"{hasil['baru']} baru, {hasil['duplikat']} duplikat, {hasil['ditolak']} ditolak. "
        f"Fakta {fakta_sebelum} -> {fakta_sesudah}")
    return hasil


def _proses(cur, id_run, mode, hanya_file, log):
    # ---- Dimensi master --------------------------------------------------
    n_toko, n_produk = muat_master(cur)
    log(f"Dimensi master: {n_toko} toko & {n_produk} produk baru/berubah")

    # ---- Pilih file yang akan diproses -----------------------------------
    semua = daftar_file_incoming()
    if hanya_file:
        semua = [p for p in semua if p.name in set(hanya_file)]
    checksum = {p.name: md5_file(p) for p in semua}
    if mode == "baru":
        sudah = {(r["nama_file"], r["checksum_md5"]) for r in cur.execute(
            "SELECT DISTINCT nama_file, checksum_md5 FROM etl_file_log").fetchall()}
        files = [p for p in semua if (p.name, checksum[p.name]) not in sudah]
    else:
        files = semua

    kosong = dict(jumlah_file=0, dibaca=0, baru=0, duplikat=0, ditolak=0, file=[])
    if not files:
        kosong["pesan"] = "Tidak ada file baru. Semua file sudah pernah dimuat."
        log(kosong["pesan"])
        return kosong

    # ---- EXTRACT: CSV -> staging ------------------------------------------
    cur.execute("TRUNCATE staging.stg_penjualan RESTART IDENTITY")
    for p in files:
        copy_csv(cur, p, "staging.stg_penjualan", KOLOM_PENJUALAN)
        cur.execute("UPDATE staging.stg_penjualan SET nama_file = %s WHERE nama_file IS NULL",
                    (p.name,))
    log(f"Extract: {len(files)} file disalin ke staging")

    # ---- TRANSFORM: rapikan + validasi ------------------------------------
    cur.execute("DROP TABLE IF EXISTS tmp_bersih")
    cur.execute("""
        CREATE TEMP TABLE tmp_bersih AS
        WITH rapi AS (
            SELECT s.no_baris, s.nama_file,
                   s.id_transaksi AS raw_trx, s.tanggal AS raw_tgl, s.id_toko AS raw_toko,
                   s.sku AS raw_sku, s.qty AS raw_qty, s.harga_satuan AS raw_harga,
                   upper(btrim(s.id_transaksi))          AS id_transaksi,
                   staging.coba_tanggal(s.tanggal)       AS tanggal,
                   upper(btrim(s.id_toko))               AS kode_toko,
                   upper(btrim(s.sku))                   AS sku,
                   CASE WHEN btrim(s.qty) ~ '^-?\\d+$'
                        THEN btrim(s.qty)::INTEGER END   AS qty,
                   CASE WHEN btrim(s.harga_satuan) ~ '^\\d+(\\.\\d+)?$'
                        THEN btrim(s.harga_satuan)::NUMERIC END AS harga_satuan
            FROM staging.stg_penjualan s
        )
        SELECT r.*, t.id_toko, p.id_produk,
               CASE
                 WHEN coalesce(r.id_transaksi, '') = '' THEN 'id_transaksi kosong'
                 WHEN r.tanggal IS NULL                 THEN 'tanggal tidak valid'
                 WHEN r.qty IS NULL                     THEN 'qty bukan angka'
                 WHEN r.qty <= 0                        THEN 'qty harus > 0'
                 WHEN r.harga_satuan IS NULL OR r.harga_satuan <= 0
                                                        THEN 'harga tidak valid'
                 WHEN t.id_toko IS NULL                 THEN 'toko tidak dikenal'
                 WHEN p.id_produk IS NULL               THEN 'SKU tidak dikenal'
               END AS alasan
        FROM rapi r
        LEFT JOIN dim_toko   t ON t.kode_toko = r.kode_toko
        LEFT JOIN dim_produk p ON p.sku       = r.sku
    """)

    cur.execute("""
        INSERT INTO etl_reject (id_run, nama_file, id_transaksi, tanggal, id_toko, sku,
                                qty, harga_satuan, alasan)
        SELECT %s, nama_file, raw_trx, raw_tgl, raw_toko, raw_sku, raw_qty, raw_harga, alasan
        FROM tmp_bersih WHERE alasan IS NOT NULL
    """, (id_run,))
    log(f"Transform: {cur.rowcount} baris ditolak validasi")

    # ---- LOAD: dim_waktu ---------------------------------------------------
    cur.execute("""
        INSERT INTO dim_waktu (id_waktu, tanggal, hari, nama_hari, akhir_pekan,
                               bulan, nama_bulan, kuartal, tahun)
        SELECT DISTINCT
               to_char(tanggal, 'YYYYMMDD')::INTEGER,
               tanggal,
               EXTRACT(DAY FROM tanggal),
               (ARRAY['Minggu','Senin','Selasa','Rabu','Kamis','Jumat','Sabtu'])
                   [EXTRACT(DOW FROM tanggal)::INT + 1],
               EXTRACT(ISODOW FROM tanggal) IN (6, 7),
               EXTRACT(MONTH FROM tanggal),
               (ARRAY['Januari','Februari','Maret','April','Mei','Juni','Juli',
                      'Agustus','September','Oktober','November','Desember'])
                   [EXTRACT(MONTH FROM tanggal)::INT],
               EXTRACT(QUARTER FROM tanggal),
               EXTRACT(YEAR FROM tanggal)
        FROM tmp_bersih
        WHERE alasan IS NULL
        ON CONFLICT (id_waktu) DO NOTHING
    """)
    log(f"Load dim_waktu: {cur.rowcount} tanggal baru")

    # ---- LOAD: fact_penjualan (idempoten) ----------------------------------
    baru_per_file = {r["nama_file"]: r["n"] for r in cur.execute("""
        WITH ins AS (
            INSERT INTO fact_penjualan (id_transaksi, id_waktu, id_produk, id_toko,
                                        qty, harga_satuan, nilai, nama_file)
            SELECT DISTINCT ON (id_transaksi, id_produk)
                   id_transaksi,
                   to_char(tanggal, 'YYYYMMDD')::INTEGER,
                   id_produk, id_toko, qty, harga_satuan,
                   qty * harga_satuan,
                   nama_file
            FROM tmp_bersih
            WHERE alasan IS NULL
            ORDER BY id_transaksi, id_produk, no_baris
            ON CONFLICT ON CONSTRAINT uq_fact_grain DO NOTHING
            RETURNING nama_file
        )
        SELECT nama_file, count(*) AS n FROM ins GROUP BY nama_file
    """).fetchall()}

    # ---- Statistik per file ------------------------------------------------
    stat = cur.execute("""
        SELECT nama_file, count(*) AS dibaca,
               count(*) FILTER (WHERE alasan IS NOT NULL) AS ditolak
        FROM tmp_bersih GROUP BY nama_file ORDER BY nama_file
    """).fetchall()
    per_file = []
    for s in stat:
        baru = baru_per_file.get(s["nama_file"], 0)
        dup = s["dibaca"] - s["ditolak"] - baru
        per_file.append(dict(nama_file=s["nama_file"], dibaca=s["dibaca"], baru=baru,
                             duplikat=dup, ditolak=s["ditolak"]))
        cur.execute("""
            INSERT INTO etl_file_log (id_run, nama_file, checksum_md5, baris_dibaca,
                                      baris_baru, baris_duplikat, baris_ditolak)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (id_run, s["nama_file"], checksum[s["nama_file"]], s["dibaca"], baru, dup,
              s["ditolak"]))

    cur.execute("TRUNCATE staging.stg_penjualan")
    tot = lambda k: sum(f[k] for f in per_file)  # noqa: E731
    return dict(jumlah_file=len(files), dibaca=tot("dibaca"), baru=tot("baru"),
                duplikat=tot("duplikat"), ditolak=tot("ditolak"), file=per_file,
                pesan=f"{len(files)} file diproses")


# ---------------------------------------------------------------------------
# Fitur demo
# ---------------------------------------------------------------------------
def muat_hari_berikutnya(log=print):
    """Pindahkan satu file CSV 'hari berikutnya' ke folder incoming, lalu jalankan ETL."""
    antrian = daftar_file_next()
    if not antrian:
        raise RuntimeError("Tidak ada lagi file hari berikutnya di folder data/source/next.")
    f = antrian[0]
    INCOMING().mkdir(parents=True, exist_ok=True)
    shutil.move(str(f), str(INCOMING() / f.name))
    log(f"File {f.name} dipindah ke incoming (seolah-olah toko baru mengirim data)")
    hasil = run_etl(mode="baru", hanya_file=[f.name], log=log)
    hasil["file_baru"] = f.name
    return hasil


def reset_demo(log=print):
    """Kosongkan DW dan kembalikan file hari berikutnya ke antrian (untuk latihan demo)."""
    init_schema()
    NEXT().mkdir(parents=True, exist_ok=True)
    dikembalikan = 0
    for p in daftar_file_incoming():
        if p.stem.split("_")[-1] > BATAS_DATA_AWAL:
            shutil.move(str(p), str(NEXT() / p.name))
            dikembalikan += 1
    with connect() as conn:
        conn.execute("""TRUNCATE fact_penjualan, dim_waktu, dim_produk, dim_toko,
                        etl_reject, etl_file_log, etl_run,
                        staging.stg_penjualan, staging.stg_toko, staging.stg_produk
                        RESTART IDENTITY CASCADE""")
    log(f"DW dikosongkan, {dikembalikan} file dikembalikan ke antrian 'next'")
    return dikembalikan


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="ETL CSV -> DW minimarket")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--ulang", action="store_true", help="proses ulang semua file (uji idempoten)")
    g.add_argument("--berikutnya", action="store_true", help="muat 1 file hari berikutnya")
    g.add_argument("--reset", action="store_true", help="kosongkan DW untuk latihan demo")
    a = ap.parse_args()
    if a.reset:
        reset_demo()
    elif a.berikutnya:
        muat_hari_berikutnya()
    else:
        run_etl(mode="ulang_semua" if a.ulang else "baru")
