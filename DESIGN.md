# DESIGN.md — Kontrak Desain Dashboard Operasional

Dokumen ini menjadi acuan tunggal bagi desain antarmuka `dashboard/app.py` dan tema `.streamlit/config.toml`, memadukan panduan **Impeccable (Mode Operate)**, disiplin visualisasi data, dan filter **antislop**.

## 1. Tujuan & Mode Permukaan

- **Mode:** *Operate* (dashboard pemantauan data kualitas udara & kesehatan pipeline ETL/ML).
- **Audiens:** Data engineer, data scientist, dan tim operasional yang memantau hasil ingestion, kualitas data, performa model ML, serta status SLA pipeline.
- **Prinsip Utama:** Alat bantu harus terasa jernih, faktual, dan langsung terbaca—bukan halaman promosi atau kumpulan kartu dekoratif.

## 2. Sistem Warna (*Light Operational Clean*)

Seluruh pasangan teks dan latar wajib memenuhi standar kontras WCAG AA ($\ge 4.5:1$ teks normal, $\ge 3.0:1$ komponen non-teks):

| Peran Warna | Hex | Rasio Kontras Teruji | Pemakaian |
|---|---|---|---|
| Canvas Background | `#F8FAFC` | — | Latar utama halaman (`config.toml`) |
| Surface Panel | `#FFFFFF` | — | Kartu KPI, tabel, dan area grafik |
| Secondary Surface | `#F1F5F9` | — | Sidebar, bilah kontrol filter, header tabel |
| Primary Text | `#0F172A` | `17.85:1` di `#FFFFFF`, `17.06:1` di `#F8FAFC` | Judul, angka metrik utama, isi tabel |
| Secondary Text | `#334155` | `10.35:1` di `#FFFFFF` | Label penjelasan & deskripsi teknis |
| Muted Metadata | `#475569` | `7.58:1` di `#FFFFFF`, `7.24:1` di `#F8FAFC` | Satuan, sumber data, catatan waktu |
| Primary Data Accent | `#0F766E` | `5.47:1` di `#FFFFFF`, `5.23:1` di `#F8FAFC` | Fokus seri data utama, tombol/kontrol aktif |
| Neutral Reference Series | `#64748B` | `4.76:1` di `#FFFFFF` | Seri pembanding (aktual/baseline), border input |
| Semantic Good / Success | `#166534` / `#F0FDF4` | `6.81:1` | Status pipeline `SUCCESS`, kategori *Good* |
| Semantic Warning | `#92400E` / `#FFFBEB` | `6.84:1` | Peringatan SLA, kategori *Moderate* / *Sensitive* |
| Semantic Critical / Anomaly | `#991B1B` / `#FEF2F2` (titik chart `#B91C1C`) | `7.60:1` (`6.47:1` di `#FFFFFF`) | Status `FAILED`, alert `CRITICAL`, titik anomali |

**Larangan Keras Warna & Dekorasi:**
- Tidak menggunakan gradien biru-ungu, *glow* neon, *glassmorphism*, atau border sisi kiri tebal ala banner.
- Tidak menempatkan kartu di dalam kartu (*nested cards*).
- Warna merah/kuning/hijau hanya dipakai bila membawa arti status nyata (`SUCCESS`/`FAILED`/kategori AQI/anomali).

## 3. Tipografi, Angka, & Layout

- **Keluarga Font:** Sans-serif tunggal bawaan Streamlit (`sans serif`) dengan hierarki ukuran yang kompak sesuai mode *Operate*.
- **Angka Tabular Wajib:** Seluruh KPI metrik dan kolom numerik menggunakan `font-variant-numeric: tabular-nums` agar digit sejajar vertikal.
- **Tanpa Emoji Sebagai Ikon UI:** Status dan label memakai kata/kode tegas (`SUCCESS`, `FAILED`, `WARNING`, `[OK]`), bukan dekorasi emoji.
- **Layout Responsif & Anti-Overflow:** Tabel memakai `width="stretch"` (bebas *horizontal scroll leak*); raw JSON (`cleaning_impact_report.json`, `benchmark_results.json`, `lineage_manifest.json`) tidak ditampilkan mentah di layar utama melainkan dirapikan menjadi tabel perbandingan dan disimpan di `st.expander`.

## 4. Aturan Visualisasi Data (`Altair`)

1. Setiap diagram batang (`bar`) wajib memulai sumbu nilai dari `0`.
2. Selalu cantumkan satuan yang jelas pada label sumbu dan tooltip (`ug/m3`, `US AQI`, `ms`, `km/h`).
3. Gunakan maksimal satu aksen warna utama (`#0F766E`) dan satu seri pembanding netral (`#64748B`), kecuali jika ada kategori status/anomali semantik (`#B91C1C` untuk anomali, `#B45309` untuk garis batas peringatan US AQI `100` / PM2.5).
4. Tidak menggunakan sumbu Y ganda (*dual y-axis*), efek 3D, atau bayangan pada grafik.

