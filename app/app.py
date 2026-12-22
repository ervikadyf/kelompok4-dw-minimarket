"""
Dashboard Data Warehouse Penjualan Minimarket Jabodetabek (Kelompok 4).

Halaman:
  /            Beranda: ringkasan + panel ETL (jalankan, ulang, hari berikutnya, reset)
  /rollup      OLAP roll-up   : SKU -> kategori -> semua
  /drilldown   OLAP drill-down: wilayah -> kota -> toko
  /slice       OLAP slice     : satu kuartal (opsional dice + wilayah)
  /pivot       OLAP pivot     : bulan x kategori (bisa ditukar)
  /etl         Log ETL, log per file, dan baris yang ditolak
"""
import os
import sys
from decimal import Decimal
from pathlib import Path

from flask import Flask, flash, redirect, render_template, request, url_for
from psycopg import sql as psql

sys.path.insert(0, str(Path(__file__).resolve().parent))
import etl  # noqa: E402
from db import connect, init_schema, query, scalar  # noqa: E402

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "kelompok4-dw")

NAMA_BULAN = ["", "Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"]


# ---------------------------------------------------------------------------
# Filter tampilan
# ---------------------------------------------------------------------------
@app.template_filter("rp")
def format_rp(v):
    if v is None:
        return "-"
    return "Rp " + f"{float(v):,.0f}".replace(",", ".")


@app.template_filter("angka")
def format_angka(v):
    if v is None:
        return "-"
    return f"{float(v):,.0f}".replace(",", ".")


@app.template_filter("persen")
def format_persen(v):
    return "-" if v is None else f"{float(v):.1f}%".replace(".", ",")


@app.context_processor
def inject_global():
    try:
        return {"jumlah_fakta": scalar("SELECT count(*) FROM fact_penjualan")}
    except Exception:
        return {"jumlah_fakta": None}


# ---------------------------------------------------------------------------
# Beranda + panel ETL
# ---------------------------------------------------------------------------
@app.route("/")
def beranda():
    ringkas = query("""
        SELECT count(*)                       AS baris,
               count(DISTINCT f.id_transaksi) AS transaksi,
               coalesce(sum(f.qty), 0)        AS qty,
               coalesce(sum(f.nilai), 0)      AS nilai,
               min(w.tanggal)                 AS dari,
               max(w.tanggal)                 AS sampai
        FROM fact_penjualan f JOIN dim_waktu w ON w.id_waktu = f.id_waktu
    """)[0]
    dimensi = query("""
        SELECT (SELECT count(*) FROM dim_waktu)  AS waktu,
               (SELECT count(*) FROM dim_produk) AS produk,
               (SELECT count(*) FROM dim_toko)   AS toko
    """)[0]
    tren = query("""
        SELECT w.tahun, w.bulan, sum(f.nilai) AS nilai, sum(f.qty) AS qty
        FROM fact_penjualan f JOIN dim_waktu w ON w.id_waktu = f.id_waktu
        GROUP BY w.tahun, w.bulan ORDER BY w.tahun, w.bulan
    """)
    maks = max([t["nilai"] for t in tren], default=1) or 1
    harian = query("""
        SELECT w.tanggal, count(*) AS baris, sum(f.nilai) AS nilai
        FROM fact_penjualan f JOIN dim_waktu w ON w.id_waktu = f.id_waktu
        GROUP BY w.tanggal ORDER BY w.tanggal DESC LIMIT 10
    """)
    run_terakhir = query("SELECT * FROM etl_run ORDER BY id_run DESC LIMIT 1")
    file_terakhir = []
    if run_terakhir:
        file_terakhir = query(
            "SELECT * FROM etl_file_log WHERE id_run = %s ORDER BY nama_file DESC LIMIT 15",
            (run_terakhir[0]["id_run"],))
    return render_template(
        "beranda.html", r=ringkas, dim=dimensi, tren=tren, maks=maks, bulan=NAMA_BULAN,
        harian=harian, run=run_terakhir[0] if run_terakhir else None,
        file_terakhir=file_terakhir,
        antrian=[p.name for p in etl.daftar_file_next()],
        jumlah_incoming=len(etl.daftar_file_incoming()),
    )


def _jalankan(fungsi, pesan_ok):
    log = []
    try:
        hasil = fungsi(log.append)
        flash(pesan_ok(hasil), "ok")
    except Exception as e:  # tampilkan pesan yang jelas di dashboard
        flash(f"ETL gagal: {e}", "error")
    for baris in log:
        flash(baris, "log")
    return redirect(url_for("beranda"))


@app.post("/etl/jalankan")
def etl_jalankan():
    mode = "ulang_semua" if request.form.get("mode") == "ulang_semua" else "baru"
    a = format_angka
    return _jalankan(
        lambda lg: etl.run_etl(mode=mode, log=lg),
        lambda h: (f"ETL ({'proses ulang semua file' if mode == 'ulang_semua' else 'file baru'}) "
                   f"selesai: {a(h['jumlah_file'])} file, {a(h['dibaca'])} baris dibaca, "
                   f"{a(h['baru'])} baris baru masuk, {a(h['duplikat'])} duplikat dilewati, "
                   f"{a(h['ditolak'])} ditolak. Jumlah baris fakta: "
                   f"{a(h['fakta_sebelum'])} → {a(h['fakta_sesudah'])}"),
    )


@app.post("/etl/berikutnya")
def etl_berikutnya():
    a = format_angka
    return _jalankan(
        etl.muat_hari_berikutnya,
        lambda h: (f"File {h['file_baru']} dimuat: {a(h['baru'])} baris baru, "
                   f"{a(h['duplikat'])} duplikat, {a(h['ditolak'])} ditolak. Jumlah baris fakta: "
                   f"{a(h['fakta_sebelum'])} → {a(h['fakta_sesudah'])}"),
    )


@app.post("/etl/reset")
def etl_reset():
    return _jalankan(etl.reset_demo,
                     lambda n: f"DW dikosongkan. {n} file dikembalikan ke antrian hari berikutnya.")


@app.route("/etl")
def etl_log():
    runs = query("SELECT * FROM etl_run ORDER BY id_run DESC LIMIT 30")
    files = query("SELECT * FROM etl_file_log ORDER BY id DESC LIMIT 60")
    rejects = query("SELECT * FROM etl_reject ORDER BY id DESC LIMIT 100")
    return render_template("etl.html", runs=runs, files=files, rejects=rejects)


# ---------------------------------------------------------------------------
# OLAP 1: ROLL-UP  SKU -> kategori -> semua
# ---------------------------------------------------------------------------
SQL_ROLLUP = {
    "sku": """
SELECT p.kategori, p.sku, p.nama_produk,
       sum(f.qty)   AS qty,
       sum(f.nilai) AS nilai
FROM fact_penjualan f
JOIN dim_produk p ON p.id_produk = f.id_produk
WHERE (%(kategori)s = '' OR p.kategori = %(kategori)s)
GROUP BY p.kategori, p.sku, p.nama_produk
ORDER BY p.kategori, nilai DESC""",
    "kategori": """
SELECT p.kategori,
       count(DISTINCT p.sku) AS jumlah_sku,
       sum(f.qty)   AS qty,
       sum(f.nilai) AS nilai
FROM fact_penjualan f
JOIN dim_produk p ON p.id_produk = f.id_produk
GROUP BY p.kategori
ORDER BY nilai DESC""",
    "semua": """
SELECT 'Semua produk' AS label,
       count(DISTINCT p.sku)  AS jumlah_sku,
       count(DISTINCT p.kategori) AS jumlah_kategori,
       sum(f.qty)   AS qty,
       sum(f.nilai) AS nilai
FROM fact_penjualan f
JOIN dim_produk p ON p.id_produk = f.id_produk""",
    "rollup": """
-- Operator ROLLUP: subtotal per kategori + total keseluruhan dalam satu query
SELECT p.kategori, p.sku, max(p.nama_produk) AS nama_produk,
       GROUPING(p.kategori, p.sku) AS tingkat,  -- 0=SKU, 1=subtotal kategori, 3=total
       sum(f.qty)   AS qty,
       sum(f.nilai) AS nilai
FROM fact_penjualan f
JOIN dim_produk p ON p.id_produk = f.id_produk
WHERE (%(kategori)s = '' OR p.kategori = %(kategori)s)
GROUP BY ROLLUP (p.kategori, p.sku)
ORDER BY p.kategori NULLS LAST, tingkat DESC, nilai DESC""",
}


@app.route("/rollup")
def rollup():
    level = request.args.get("level", "sku")
    if level not in SQL_ROLLUP:
        level = "sku"
    kategori = request.args.get("kategori", "")
    rows = query(SQL_ROLLUP[level], {"kategori": kategori})
    total = sum((r["nilai"] or 0) for r in rows if r.get("tingkat", 0) == 0) or 1
    maks = max([r["nilai"] or 0 for r in rows if r.get("tingkat", 0) == 0], default=1) or 1
    daftar_kategori = [r["kategori"] for r in query(
        "SELECT DISTINCT kategori FROM dim_produk ORDER BY 1")]
    return render_template("rollup.html", level=level, kategori=kategori, rows=rows,
                           total=total, maks=maks, daftar_kategori=daftar_kategori,
                           sql=SQL_ROLLUP[level].strip())


# ---------------------------------------------------------------------------
# OLAP 2: DRILL-DOWN  wilayah -> kota -> toko
# ---------------------------------------------------------------------------
@app.route("/drilldown")
def drilldown():
    wilayah = request.args.get("wilayah", "")
    kota = request.args.get("kota", "")
    if not wilayah:
        level, kolom, where = "wilayah", "t.wilayah", "TRUE"
    elif not kota:
        level, kolom, where = "kota", "t.kota", "t.wilayah = %(wilayah)s"
    else:
        level, kolom, where = "toko", "t.nama_toko", "t.wilayah = %(wilayah)s AND t.kota = %(kota)s"
    sql_text = f"""
SELECT {kolom} AS label,
       count(DISTINCT t.id_toko)      AS jumlah_toko,
       count(DISTINCT f.id_transaksi) AS transaksi,
       sum(f.qty)   AS qty,
       sum(f.nilai) AS nilai
FROM fact_penjualan f
JOIN dim_toko t ON t.id_toko = f.id_toko
WHERE {where}
GROUP BY {kolom}
ORDER BY nilai DESC"""
    rows = query(sql_text, {"wilayah": wilayah, "kota": kota})
    total = sum(r["nilai"] or 0 for r in rows) or 1
    maks = max([r["nilai"] or 0 for r in rows], default=1) or 1

    # Tren bulanan untuk tingkat yang sedang dilihat (konteks tambahan)
    tren = query(f"""
        SELECT w.tahun, w.bulan, sum(f.nilai) AS nilai
        FROM fact_penjualan f
        JOIN dim_toko t  ON t.id_toko  = f.id_toko
        JOIN dim_waktu w ON w.id_waktu = f.id_waktu
        WHERE {where}
        GROUP BY w.tahun, w.bulan ORDER BY w.tahun, w.bulan
    """, {"wilayah": wilayah, "kota": kota})
    maks_tren = max([t["nilai"] for t in tren], default=1) or 1
    return render_template("drilldown.html", level=level, wilayah=wilayah, kota=kota,
                           rows=rows, total=total, maks=maks, sql=sql_text.strip(),
                           tren=tren, maks_tren=maks_tren, bulan=NAMA_BULAN)


# ---------------------------------------------------------------------------
# OLAP 3: SLICE satu kuartal (+ dice opsional dengan wilayah)
# ---------------------------------------------------------------------------
@app.route("/slice")
def slice_():
    pilihan = query("SELECT DISTINCT tahun, kuartal FROM dim_waktu ORDER BY tahun, kuartal")
    tahun_list = sorted({p["tahun"] for p in pilihan})
    tahun = request.args.get("tahun", type=int) or (tahun_list[0] if tahun_list else 2025)
    kuartal = request.args.get("kuartal", type=int) or 2
    wilayah = request.args.get("wilayah", "")
    params = {"tahun": tahun, "kuartal": kuartal, "wilayah": wilayah}
    where = ("w.tahun = %(tahun)s AND w.kuartal = %(kuartal)s"
             + (" AND t.wilayah = %(wilayah)s" if wilayah else ""))
    dari = """
FROM fact_penjualan f
JOIN dim_waktu  w ON w.id_waktu  = f.id_waktu
JOIN dim_produk p ON p.id_produk = f.id_produk
JOIN dim_toko   t ON t.id_toko   = f.id_toko"""
    sql_kategori = f"""
SELECT p.kategori,
       sum(f.qty)   AS qty,
       sum(f.nilai) AS nilai
{dari.strip()}
WHERE {where}      -- <== SLICE: hanya satu kuartal
GROUP BY p.kategori
ORDER BY nilai DESC"""
    per_kategori = query(sql_kategori, params)
    per_bulan = query(f"""
        SELECT w.bulan, w.nama_bulan, count(DISTINCT f.id_transaksi) AS transaksi,
               sum(f.qty) AS qty, sum(f.nilai) AS nilai
        {dari} WHERE {where}
        GROUP BY w.bulan, w.nama_bulan ORDER BY w.bulan""", params)
    per_wilayah = query(f"""
        SELECT t.wilayah, sum(f.qty) AS qty, sum(f.nilai) AS nilai
        {dari} WHERE {where}
        GROUP BY t.wilayah ORDER BY nilai DESC""", params)
    top_sku = query(f"""
        SELECT p.sku, p.nama_produk, p.kategori, sum(f.qty) AS qty, sum(f.nilai) AS nilai
        {dari} WHERE {where}
        GROUP BY p.sku, p.nama_produk, p.kategori ORDER BY nilai DESC LIMIT 10""", params)
    total_tahun = scalar("""
        SELECT sum(f.nilai) FROM fact_penjualan f JOIN dim_waktu w ON w.id_waktu = f.id_waktu
        WHERE w.tahun = %(tahun)s""", params) or 0
    total = sum(r["nilai"] or 0 for r in per_kategori)
    maks = max([r["nilai"] or 0 for r in per_kategori], default=1) or 1
    wilayah_list = [r["wilayah"] for r in query("SELECT DISTINCT wilayah FROM dim_toko ORDER BY 1")]
    return render_template(
        "slice.html", tahun=tahun, kuartal=kuartal, wilayah=wilayah, tahun_list=tahun_list,
        pilihan=pilihan, wilayah_list=wilayah_list, per_kategori=per_kategori,
        per_bulan=per_bulan, per_wilayah=per_wilayah, top_sku=top_sku, total=total,
        total_tahun=total_tahun, maks=maks, sql=sql_kategori.strip())


# ---------------------------------------------------------------------------
# OLAP 4: PIVOT bulan x kategori
# ---------------------------------------------------------------------------
@app.route("/pivot")
def pivot():
    ukuran = request.args.get("ukuran", "nilai")
    if ukuran not in ("nilai", "qty"):
        ukuran = "nilai"
    tukar = request.args.get("tukar") == "1"
    tahun_list = [r["tahun"] for r in query("SELECT DISTINCT tahun FROM dim_waktu ORDER BY 1")]
    tahun = request.args.get("tahun", "")
    filter_tahun = psql.SQL("TRUE")
    if tahun.isdigit():
        filter_tahun = psql.SQL("w.tahun = {}").format(psql.Literal(int(tahun)))

    kategori = [r["kategori"] for r in query("SELECT DISTINCT kategori FROM dim_produk ORDER BY 1")]
    periode = query(psql.SQL(
        "SELECT DISTINCT tahun, bulan FROM dim_waktu w WHERE {} ORDER BY tahun, bulan"
    ).format(filter_tahun))
    ukur = psql.Identifier("f", ukuran)

    if not tukar:
        # Baris = bulan, kolom = kategori
        kolom_label = kategori
        kolom = [psql.SQL("sum({u}) FILTER (WHERE p.kategori = {v}) AS {a}").format(
            u=ukur, v=psql.Literal(k), a=psql.Identifier(k)) for k in kategori]
        q = psql.SQL("""SELECT w.tahun || '-' || lpad(w.bulan::text, 2, '0') AS baris,
       {kolom},
       sum({u}) AS total
FROM fact_penjualan f
JOIN dim_waktu  w ON w.id_waktu  = f.id_waktu
JOIN dim_produk p ON p.id_produk = f.id_produk
WHERE {ft}
GROUP BY w.tahun, w.bulan
ORDER BY w.tahun, w.bulan""").format(
            kolom=psql.SQL(",\n       ").join(kolom), u=ukur, ft=filter_tahun)
    else:
        # Baris = kategori, kolom = bulan  (pivot ditukar)
        kolom_label = [f"{p['tahun']}-{p['bulan']:02d}" for p in periode]
        kolom = [psql.SQL(
            "sum({u}) FILTER (WHERE w.tahun = {t} AND w.bulan = {b}) AS {a}").format(
            u=ukur, t=psql.Literal(p["tahun"]), b=psql.Literal(p["bulan"]),
            a=psql.Identifier(lbl)) for p, lbl in zip(periode, kolom_label)]
        q = psql.SQL("""SELECT p.kategori AS baris,
       {kolom},
       sum({u}) AS total
FROM fact_penjualan f
JOIN dim_waktu  w ON w.id_waktu  = f.id_waktu
JOIN dim_produk p ON p.id_produk = f.id_produk
WHERE {ft}
GROUP BY p.kategori
ORDER BY p.kategori""").format(
            kolom=psql.SQL(",\n       ").join(kolom), u=ukur, ft=filter_tahun)

    with connect() as conn:
        sql_text = q.as_string(conn)
        rows = conn.execute(q).fetchall() if kolom else []
    rows = [{k: float(v) if isinstance(v, Decimal) else v for k, v in r.items()} for r in rows]

    nilai_sel = [r[k] or 0 for r in rows for k in kolom_label]
    maks = max(nilai_sel, default=1) or 1
    total_kolom = {k: sum(r[k] or 0 for r in rows) for k in kolom_label}
    total_semua = sum(r["total"] or 0 for r in rows)
    return render_template(
        "pivot.html", rows=rows, kolom_label=kolom_label, ukuran=ukuran, tukar=tukar,
        tahun=tahun, tahun_list=tahun_list, maks=maks, total_kolom=total_kolom,
        total_semua=total_semua, sql=sql_text)


@app.errorhandler(Exception)
def tangani_error(e):
    import psycopg
    from werkzeug.exceptions import HTTPException
    if isinstance(e, HTTPException):
        return e
    if isinstance(e, psycopg.OperationalError):
        return render_template("error.html",
                               pesan="Database data warehouse tidak dapat dihubungi. "
                                     "Pastikan container/servis PostgreSQL menyala."), 503
    return render_template("error.html", pesan=str(e)), 500


if __name__ == "__main__":
    init_schema()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)),
            debug=os.environ.get("FLASK_DEBUG") == "1")
