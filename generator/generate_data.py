"""
Generator data sintetik Kelompok 4 - Penjualan Minimarket Jabodetabek.

Menghasilkan SUMBER DATA berupa file CSV (terpisah dari data warehouse):
  data/source/master/toko.csv            -> 20 toko
  data/source/master/produk.csv          -> 200 produk (SKU)
  data/source/incoming/penjualan_YYYYMMDD.csv  -> 365 file harian (1 Jan - 31 Des 2025),
                                                   total tepat 50.000 baris detail
  data/source/next/penjualan_YYYYMMDD.csv      -> 7 file "hari berikutnya" (1-7 Jan 2026)
                                                   untuk demo "muat CSV hari berikutnya"

Format CSV penjualan: id_transaksi,tanggal,id_toko,sku,qty,harga_satuan
Grain: satu baris = satu SKU dalam satu transaksi.

Semua data sintetik (nama toko & produk generik, tanpa merek asli).
Seed tetap -> hasil selalu sama setiap kali dijalankan.

Pemakaian:  python generator/generate_data.py [--out data/source]
"""
import argparse
import csv
import random
import shutil
from datetime import date, timedelta
from pathlib import Path

SEED = 20250404  # angka 4 = kelompok 4
TOTAL_BARIS = 50_000
TAHUN = 2025
NEXT_HARI = 7

# --------------------------------------------------------------------------
# Toko: 20 toko, hierarki wilayah (provinsi) -> kota -> toko
# --------------------------------------------------------------------------
SEBARAN_TOKO = [
    ("DKI Jakarta", "Jakarta Selatan", 2),
    ("DKI Jakarta", "Jakarta Timur", 2),
    ("DKI Jakarta", "Jakarta Barat", 2),
    ("DKI Jakarta", "Jakarta Utara", 1),
    ("DKI Jakarta", "Jakarta Pusat", 1),
    ("Jawa Barat", "Kota Bogor", 2),
    ("Jawa Barat", "Kota Depok", 2),
    ("Jawa Barat", "Kota Bekasi", 3),
    ("Banten", "Tangerang", 3),
    ("Banten", "Tangerang Selatan", 2),
]

# --------------------------------------------------------------------------
# Produk: 8 kategori x 25 SKU = 200 SKU. Nama generik (tanpa merek).
# (nama dasar, [varian ukuran], harga dasar rupiah)
# --------------------------------------------------------------------------
KATALOG = {
    "Minuman": [
        ("Air Mineral", ["330ml", "600ml", "1500ml"], 3500),
        ("Teh Kemasan", ["250ml", "350ml", "500ml"], 4500),
        ("Kopi Siap Minum", ["180ml", "240ml"], 7000),
        ("Minuman Isotonik", ["350ml", "500ml"], 7500),
        ("Jus Buah", ["250ml", "1L"], 9000),
        ("Minuman Soda", ["330ml", "1L", "1.5L"], 8000),
        ("Kopi Sachet", ["isi 5", "isi 10"], 12000),
        ("Teh Celup", ["isi 25", "isi 50"], 9500),
        ("Sirup Rasa Buah", ["460ml", "620ml"], 18000),
        ("Minuman Energi", ["150ml"], 6500),
        ("Air Kelapa", ["330ml", "1L"], 9000),
        ("Teh Hijau Botol", ["450ml"], 6500),
    ],
    "Makanan Ringan": [
        ("Keripik Kentang", ["35g", "68g", "120g"], 9000),
        ("Keripik Singkong", ["60g", "140g"], 8000),
        ("Biskuit Kelapa", ["100g", "250g"], 7500),
        ("Wafer Cokelat", ["21g", "110g"], 6000),
        ("Kacang Atom", ["100g", "250g"], 9500),
        ("Cokelat Batang", ["30g", "62g", "100g"], 11000),
        ("Permen Mint", ["pak", "toples"], 4000),
        ("Biskuit Krim", ["126g", "300g"], 8500),
        ("Kerupuk Udang", ["80g", "200g"], 10000),
        ("Popcorn Karamel", ["70g", "150g"], 12000),
        ("Kue Kering Nastar", ["250g"], 35000),
        ("Stik Keju", ["80g", "180g"], 10500),
    ],
    "Mi & Bahan Pokok": [
        ("Mi Instan Goreng", ["satuan", "isi 5"], 3200),
        ("Mi Instan Kuah Ayam", ["satuan", "isi 5"], 3000),
        ("Mi Instan Kuah Soto", ["satuan", "isi 5"], 3000),
        ("Beras Premium", ["2kg", "5kg"], 32000),
        ("Minyak Goreng", ["1L", "2L"], 19000),
        ("Gula Pasir", ["500g", "1kg"], 9000),
        ("Tepung Terigu", ["500g", "1kg"], 7500),
        ("Telur Ayam", ["isi 6", "isi 10"], 17000),
        ("Bihun Jagung", ["175g", "350g"], 6000),
        ("Sarden Kaleng", ["155g", "425g"], 11000),
        ("Kornet Sapi", ["198g"], 26000),
        ("Mi Telur Kering", ["200g"], 8000),
        ("Kacang Hijau", ["500g", "1kg"], 14000),
        ("Oatmeal", ["200g"], 16000),
    ],
    "Susu & Olahan": [
        ("Susu UHT Cokelat", ["125ml", "200ml", "1L"], 6000),
        ("Susu UHT Plain", ["200ml", "1L"], 6000),
        ("Susu Kental Manis", ["sachet", "370g"], 12000),
        ("Yogurt Minum", ["70ml", "250ml"], 7000),
        ("Susu Bubuk Dewasa", ["400g", "800g"], 55000),
        ("Keju Cheddar", ["165g", "250g"], 22000),
        ("Mentega", ["200g"], 15000),
        ("Es Krim Cup", ["vanila", "cokelat", "stroberi"], 9000),
        ("Susu Kedelai", ["250ml", "1L"], 7000),
        ("Susu Fermentasi", ["5 x 65ml"], 13000),
        ("Margarin", ["200g"], 8500),
        ("Krimer Kental", ["500g"], 14000),
        ("Susu Cokelat Kotak", ["isi 6", "isi 12"], 24000),
        ("Puding Susu", ["cup"], 6000),
    ],
    "Kebutuhan Rumah": [
        ("Sabun Cuci Piring", ["400ml", "800ml"], 9500),
        ("Deterjen Bubuk", ["800g", "1.8kg"], 22000),
        ("Pelembut Pakaian", ["800ml", "1.6L"], 18000),
        ("Pembersih Lantai", ["800ml", "1.6L"], 15000),
        ("Tisu Wajah", ["200 lembar", "250 lembar"], 14000),
        ("Tisu Gulung", ["isi 4", "isi 10"], 16000),
        ("Kantong Sampah", ["isi 10", "isi 30"], 12000),
        ("Obat Nyamuk Bakar", ["isi 10"], 7000),
        ("Pengharum Ruangan", ["gel", "semprot"], 17000),
        ("Baterai AA", ["isi 2", "isi 4"], 16000),
        ("Korek Api Gas", ["satuan"], 4000),
        ("Spons Cuci", ["isi 3"], 8000),
        ("Pemutih Pakaian", ["500ml", "1L"], 9000),
        ("Sapu Lidi", ["satuan"], 15000),
        ("Lilin", ["isi 6"], 8000),
    ],
    "Perawatan Diri": [
        ("Sabun Mandi Batang", ["85g", "isi 4"], 4500),
        ("Sabun Mandi Cair", ["250ml", "450ml"], 21000),
        ("Sampo", ["sachet", "170ml", "340ml"], 18000),
        ("Pasta Gigi", ["75g", "190g"], 11000),
        ("Sikat Gigi", ["lembut", "sedang"], 9000),
        ("Deodoran", ["roll on", "semprot"], 19000),
        ("Pembalut", ["isi 8", "isi 16"], 13000),
        ("Popok Bayi", ["M isi 20", "L isi 18"], 62000),
        ("Losion Tubuh", ["100ml", "200ml"], 22000),
        ("Pisau Cukur", ["isi 2"], 12000),
        ("Kapas Wajah", ["50g"], 9000),
        ("Minyak Kayu Putih", ["30ml", "60ml"], 14000),
        ("Bedak Bayi", ["100g", "200g"], 10000),
    ],
    "Roti & Kue": [
        ("Roti Tawar", ["kupas", "gandum"], 16000),
        ("Roti Isi Cokelat", ["satuan"], 6000),
        ("Roti Isi Keju", ["satuan"], 6500),
        ("Roti Sobek", ["cokelat", "srikaya"], 15000),
        ("Bolu Gulung", ["pandan", "cokelat"], 22000),
        ("Donat Kemasan", ["isi 2", "isi 6"], 9000),
        ("Kue Lapis Legit", ["potong"], 28000),
        ("Pai Susu", ["isi 6"], 24000),
        ("Croissant Mentega", ["satuan"], 12000),
        ("Roti Kering Bawang", ["200g"], 14000),
        ("Brownies Panggang", ["potong", "loyang"], 18000),
        ("Roti Pisang", ["satuan"], 6000),
        ("Roti Kopi", ["satuan"], 6000),
        ("Bakpia", ["isi 10", "isi 20"], 25000),
        ("Kue Bolu Kukus", ["isi 4"], 12000),
        ("Roti Gandum Kismis", ["satuan"], 8000),
        ("Muffin Cokelat", ["satuan", "isi 3"], 9000),
        ("Kue Semprit", ["250g"], 30000),
    ],
    "Bumbu Dapur": [
        ("Kecap Manis", ["sachet", "275ml", "550ml"], 12000),
        ("Saus Sambal", ["135ml", "340ml"], 9500),
        ("Saus Tomat", ["135ml", "340ml"], 8500),
        ("Garam Beryodium", ["250g", "500g"], 4000),
        ("Penyedap Rasa", ["sachet", "100g"], 5000),
        ("Bumbu Nasi Goreng", ["sachet"], 3500),
        ("Bumbu Rendang", ["sachet"], 6500),
        ("Santan Kemasan", ["65ml", "200ml"], 5500),
        ("Merica Bubuk", ["sachet", "50g"], 4500),
        ("Kaldu Blok Ayam", ["isi 6"], 7500),
        ("Bawang Goreng", ["100g"], 15000),
        ("Bumbu Opor", ["sachet"], 6500),
        ("Terasi Udang", ["sachet"], 3000),
        ("Cuka Masak", ["150ml"], 5000),
        ("Saus Tiram", ["133ml", "260ml"], 11000),
        ("Kecap Asin", ["135ml"], 8000),
    ],
}

# Musiman per kategori (indeks bulan 1..12). Lebaran 2025 jatuh 31 Maret,
# jadi Maret naik untuk kue/bumbu/bahan pokok; Juli-September musim kemarau
# untuk minuman; Desember libur akhir tahun.
MUSIMAN = {
    "Minuman":          [1.0, 1.0, 1.05, 1.0, 1.05, 1.1, 1.25, 1.3, 1.25, 1.1, 1.0, 1.1],
    "Makanan Ringan":   [1.05, 1.0, 1.15, 1.0, 1.0, 1.05, 1.1, 1.0, 1.0, 1.0, 1.0, 1.25],
    "Mi & Bahan Pokok": [1.1, 1.15, 1.3, 1.0, 0.95, 0.95, 1.0, 1.0, 1.0, 1.05, 1.15, 1.2],
    "Susu & Olahan":    [1.0, 1.0, 1.1, 1.0, 1.0, 1.1, 1.15, 1.0, 1.0, 1.0, 1.0, 1.1],
    "Kebutuhan Rumah":  [1.0, 1.0, 1.2, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.1],
    "Perawatan Diri":   [1.0, 1.0, 1.1, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.05],
    "Roti & Kue":       [1.0, 1.0, 1.6, 1.1, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.5],
    "Bumbu Dapur":      [1.0, 1.05, 1.5, 1.0, 1.0, 1.15, 1.0, 1.0, 1.0, 1.0, 1.0, 1.15],
}

# Total keramaian per bulan (dipakai untuk membagi 50.000 baris ke 365 hari)
BOBOT_BULAN = [0.95, 0.9, 1.2, 0.95, 0.95, 1.0, 1.05, 1.0, 0.95, 0.95, 0.95, 1.25]


def buat_toko():
    toko = []
    n = 1
    for wilayah, kota, jumlah in SEBARAN_TOKO:
        for i in range(1, jumlah + 1):
            toko.append({
                "id_toko": f"T{n:02d}",
                "nama_toko": f"Mini Mart {kota} {i:02d}",
                "kota": kota,
                "wilayah": wilayah,
                # bobot keramaian toko (toko di kota padat sedikit lebih ramai)
                "_bobot": round(random.uniform(0.7, 1.4), 2),
            })
            n += 1
    assert len(toko) == 20
    return toko


def buat_produk():
    produk = []
    n = 1
    for kategori, items in KATALOG.items():
        daftar = []
        for nama, varian, harga in items:
            for v_idx, v in enumerate(varian):
                faktor = 1 + 0.9 * v_idx  # varian lebih besar -> lebih mahal
                h = int(round(harga * faktor / 500.0)) * 500
                daftar.append((f"{nama} {v}", max(h, 1000)))
        daftar = daftar[:25]
        assert len(daftar) == 25, (kategori, len(daftar))
        for nama, harga in daftar:
            produk.append({
                "sku": f"SKU-{n:04d}",
                "nama_produk": nama,
                "kategori": kategori,
                "harga": harga,
                # popularitas: produk murah & kecil cenderung lebih laku
                "_pop": round(random.paretovariate(1.6), 3),
            })
            n += 1
    assert len(produk) == 200
    return produk


def tulis_csv(path, rows, kolom):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=kolom, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def bagi_baris_per_hari(hari_list, total):
    """Bagi total baris ke tiap hari secara proporsional bobot (jumlah tepat = total)."""
    bobot = []
    for d in hari_list:
        b = BOBOT_BULAN[d.month - 1]
        if d.weekday() >= 5:      # Sabtu/Minggu lebih ramai
            b *= 1.25
        if d.day >= 25 or d.day <= 2:  # sekitar gajian
            b *= 1.1
        b *= random.uniform(0.85, 1.15)
        bobot.append(b)
    s = sum(bobot)
    mentah = [total * b / s for b in bobot]
    hasil = [int(x) for x in mentah]
    sisa = total - sum(hasil)
    urut = sorted(range(len(mentah)), key=lambda i: mentah[i] - hasil[i], reverse=True)
    for i in urut[:sisa]:
        hasil[i] += 1
    return hasil


def baris_satu_hari(d, n_baris, toko, produk):
    """Buat transaksi untuk satu hari sampai tepat n_baris detail."""
    bobot_toko = [t["_bobot"] for t in toko]
    bobot_produk = [p["_pop"] * MUSIMAN[p["kategori"]][d.month - 1] for p in produk]
    rows = []
    no_trx = {}
    while len(rows) < n_baris:
        t = random.choices(toko, weights=bobot_toko)[0]
        no_trx[t["id_toko"]] = no_trx.get(t["id_toko"], 0) + 1
        id_trx = f"TRX-{d:%Y%m%d}-{t['id_toko']}-{no_trx[t['id_toko']]:04d}"
        n_item = min(random.choices([1, 2, 3, 4, 5, 6], weights=[22, 28, 22, 14, 9, 5])[0],
                     n_baris - len(rows))
        dipilih = set()
        while len(dipilih) < n_item:
            dipilih.add(random.choices(range(len(produk)), weights=bobot_produk)[0])
        for idx in sorted(dipilih):
            p = produk[idx]
            qty = random.choices([1, 2, 3, 4, 6, 12], weights=[55, 22, 10, 6, 4, 3])[0]
            harga = p["harga"]
            if random.random() < 0.08:        # promo diskon 10-20%
                harga = int(round(harga * random.choice([0.8, 0.85, 0.9]) / 100.0)) * 100
            rows.append({
                "id_transaksi": id_trx,
                "tanggal": d.isoformat(),
                "id_toko": t["id_toko"],
                "sku": p["sku"],
                "qty": qty,
                "harga_satuan": harga,
            })
    return rows


KOLOM_PENJUALAN = ["id_transaksi", "tanggal", "id_toko", "sku", "qty", "harga_satuan"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "data" / "source"))
    args = ap.parse_args()
    out = Path(args.out)

    random.seed(SEED)
    toko = buat_toko()
    produk = buat_produk()

    for sub in ("incoming", "next"):
        if (out / sub).exists():
            shutil.rmtree(out / sub)
        (out / sub).mkdir(parents=True)

    tulis_csv(out / "master" / "toko.csv", toko, ["id_toko", "nama_toko", "kota", "wilayah"])
    tulis_csv(out / "master" / "produk.csv", produk, ["sku", "nama_produk", "kategori", "harga"])

    # 12 bulan data awal: 1 Jan 2025 - 31 Des 2025
    awal = date(TAHUN, 1, 1)
    hari_list = [awal + timedelta(days=i) for i in range((date(TAHUN + 1, 1, 1) - awal).days)]
    per_hari = bagi_baris_per_hari(hari_list, TOTAL_BARIS)
    total = 0
    for d, n in zip(hari_list, per_hari):
        rows = baris_satu_hari(d, n, toko, produk)
        tulis_csv(out / "incoming" / f"penjualan_{d:%Y%m%d}.csv", rows, KOLOM_PENJUALAN)
        total += len(rows)

    # File "hari berikutnya" untuk demo (1-7 Jan 2026)
    for i in range(NEXT_HARI):
        d = date(TAHUN + 1, 1, 1) + timedelta(days=i)
        n = random.randint(140, 190)
        rows = baris_satu_hari(d, n, toko, produk)
        if i == 0:
            # Sisipkan beberapa baris kotor untuk menunjukkan tahap Transform/validasi
            rows.append({**rows[0]})  # duplikat persis (id_transaksi+sku sama)
            rows.append({"id_transaksi": f"TRX-{d:%Y%m%d}-T99-0001", "tanggal": d.isoformat(),
                         "id_toko": "T99", "sku": "SKU-0001", "qty": 1, "harga_satuan": 3500})
            rows.append({"id_transaksi": f"TRX-{d:%Y%m%d}-T01-9999", "tanggal": d.isoformat(),
                         "id_toko": "T01", "sku": "SKU-9999", "qty": 2, "harga_satuan": 5000})
            rows.append({"id_transaksi": f"TRX-{d:%Y%m%d}-T02-9999", "tanggal": d.isoformat(),
                         "id_toko": "T02", "sku": "SKU-0010", "qty": 0, "harga_satuan": 9000})
        tulis_csv(out / "next" / f"penjualan_{d:%Y%m%d}.csv", rows, KOLOM_PENJUALAN)

    print(f"Toko: {len(toko)}, produk: {len(produk)}")
    print(f"File harian 2025: {len(hari_list)} file, total {total} baris")
    print(f"File hari berikutnya: {NEXT_HARI} file di {out / 'next'}")


if __name__ == "__main__":
    main()
