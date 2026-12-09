# Laporan Proyek Data Engineering & Data Analytics
## Analisis Pemerataan Fasilitas dan Sumber Daya Kesehatan Berdasarkan Jumlah Penduduk Kabupaten/Kota di Provinsi Sulawesi Tenggara

### 1. Identitas & Tujuan Penelitian
- **Judul**: Analisis Pemerataan Fasilitas dan Sumber Daya Kesehatan Berdasarkan Jumlah Penduduk Kabupaten/Kota di Provinsi Sulawesi Tenggara.
- **Wilayah & Periode**: 17 Kabupaten/Kota di Provinsi Sulawesi Tenggara (Tahun 2022-2023).
- **Sumber Data (BPS WebAPI Domain 7400)**: Fasilitas Kesehatan (Tabel Statis 4644), Tenaga Kesehatan (Variabel 819), dan Jumlah Penduduk (Variabel 371).
- **Tujuan**: Menganalisis tingkat pemerataan fasilitas dan tenaga kesehatan terhadap jumlah penduduk menggunakan indikator rasio per 10.000 penduduk.

### 2. Arsitektur Sistem (8 Tahap)
1. **Data Gathering**: Apache Airflow (`etl_bps_kesehatan_sultra`) menarik data otomatis dari BPS WebAPI.
2. **Data Loading**: PostgreSQL schema `raw_bps` (`raw_fasilitas_kesehatan` 36 baris, `raw_tenaga_kesehatan` 432 baris, `raw_jumlah_penduduk` 36 baris).
3. **Data Assessing**: Audit NULL, duplikasi, inkonsistensi nama wilayah, karakter `-`, dan outlier 1,5 x IQR (`01_data_wrangling.ipynb`).
4. **Data Cleaning**: Pembersihan terpisah per tabel (hapus agregat provinsi, standarisasi 17 kab/kota, tipe int64, imputasi 0).
5. **Data Reassessing**: Validasi 0 NULL, 0 duplikat, dan kesesuaian 17 kabupaten/kota.
6. **Data Joining**: `INNER JOIN` ketiga tabel ke schema `clean_data` dengan constraint **Primary Key** & **Foreign Key**.
7. **EDA**: Analisis 6 pertanyaan penelitian dan 6 grafik di `outputs/charts/` (`02_exploratory_data_analysis.ipynb`).
8. **Dashboard**: Visualisasi interaktif Metabase (`http://localhost:3000`) terhubung ke schema `clean_data`.

### 3. Ringkasan Jawaban 6 Pertanyaan Penelitian (Data 2023)
1. **Distribusi Fasilitas Kesehatan**: Total **351 unit** (naik dari 336 pada 2022). Tertinggi: **Muna** (36 unit) & **Kota Kendari** (35 unit, 20 RS); terendah: **Konawe Kepulauan** (10 unit).
2. **Distribusi Tenaga Kesehatan**: Total **58.936 orang** (29.468 formal & 29.468 tradisional). Tertinggi: **Kota Kendari** (9.052 total / 4.526 formal); terendah: **Konawe Kepulauan** (1.262 total / 631 formal).
3. **Peringkat Jumlah Penduduk**: Total **2.749.010 jiwa** (naik dari 2.704.600 pada 2022). Tertinggi: **Kota Kendari** (364.220 jiwa); terendah: **Konawe Kepulauan** (39.000 jiwa) — selisih 9,34 kali lipat.
4. **Rasio Fasilitas Kesehatan / 10.000 Penduduk**: Rata-rata provinsi **1,28** (median **1,33**). Tertinggi: **Konawe Utara** (3,18) & **Konawe Kepulauan** (2,56); terendah: **Kolaka** (0,73), **Konawe Selatan** (0,83), & **Kota Kendari** (0,96).
5. **Rasio Tenaga Kesehatan / 10.000 Penduduk**: Rata-rata provinsi **214,39 total** (**107,19 formal**, median **223,10**). Tertinggi: **Konawe Utara** (345,47) & **Konawe Kepulauan** (323,59); terendah: **Konawe Selatan** (111,37), **Bombana** (164,32), & **Kolaka** (164,76).
6. **Pemetaan Ketimpangan Wilayah**: **6 daerah Prioritas Tinggi** (rasio faskes & nakes di bawah median): **Konawe Selatan**, **Kolaka**, **Buton Tengah**, **Kolaka Timur**, **Kota Baubau**, dan **Kolaka Utara**. **Konawe Selatan** dan **Kolaka** memiliki tekanan beban tertinggi karena populasinya 4 besar provinsi namun rasionya paling rendah.

### 4. Kesimpulan & Keterbatasan Indikator
- **Kesimpulan**: Secara absolut sumber daya kesehatan terpusat di Kota Kendari, Konawe, dan Muna, tetapi secara proporsional terhadap populasi, wilayah berpenduduk besar seperti **Konawe Selatan** dan **Kolaka** mengalami rasio ketersediaan terendah.
- **Keterbatasan**: Rasio per 10.000 penduduk mengukur kuantitas unit dan SDM, namun belum mencakup kapasitas tempat tidur RS, kelengkapan alat spesialistik, hambatan geografis kepulauan, dan beban rujukan lintas daerah ke Kota Kendari serta Kota Baubau.
