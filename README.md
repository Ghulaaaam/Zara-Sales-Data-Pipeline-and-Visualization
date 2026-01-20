# Zara Sales Data Pipeline and Visualization

End-to-end data pipeline for Zara sales analysis using Airflow, PostgreSQL, Elasticsearch, and Kibana.

---

## Project Overview

Project ini berfokus pada pembangunan **data pipeline end-to-end** untuk menganalisis performa penjualan produk Zara. Pipeline dirancang untuk menangani proses ekstraksi data, transformasi dan pembersihan data, validasi kualitas data, penyimpanan data terstruktur, serta visualisasi data dalam bentuk dashboard interaktif.

Pendekatan ini bertujuan untuk memastikan data penjualan dapat diproses secara **terotomasi, terjadwal, dan konsisten**, sehingga mendukung analisis bisnis dan pengambilan keputusan yang lebih efektif.

---

## Repository Outline

Repository ini berisi beberapa komponen utama sebagai berikut:

```
1. P2M3_Achmad_Ghulam_Conceptual.txt
   - Penjelasan konsep NoSQL, Apache Airflow, Great Expectations, dan Batch Processing

2. P2M3_Achmad_Ghulam_DAG_graph.jpg
   - Diagram alur proses ETL menggunakan Apache Airflow

3. P2M3_Achmad_Ghulam_ddl.txt
   - Query SQL untuk pembuatan tabel dan proses insert data pada PostgreSQL

4. P2M3_Achmad_Ghulam_GX.ipynb
   - Notebook Great Expectations untuk validasi kualitas data hasil transformasi

5. P2M3_Achmad_Ghulam_DAG.py
   - Script DAG Airflow untuk proses extract, transform, dan load data

6. P2M3_Achmad_Ghulam_data_raw.csv
   - Dataset mentah hasil ekstraksi dari PostgreSQL

7. P2M3_Achmad_Ghulam_data_clean.csv
   - Dataset hasil transformasi yang telah dibersihkan

8. Image/
   - Kumpulan hasil visualisasi dashboard dari Kibana
```

---

## Problem Background

Data penjualan Zara masih tersimpan dalam bentuk file CSV mentah tanpa sistem penyimpanan yang terintegrasi. Kondisi ini menyulitkan proses analisis data secara cepat, terotomasi, dan terjadwal.

Selain itu, tidak adanya validasi kualitas data dapat menyebabkan inkonsistensi serta potensi kesalahan dalam analisis. Oleh karena itu, diperlukan sebuah pipeline data yang mencakup proses pembersihan, validasi, serta penyimpanan data secara terstruktur agar data dapat dimanfaatkan secara optimal untuk visualisasi dan analisis performa penjualan.

---

## Project Output

Project ini menghasilkan:

* Data pipeline otomatis untuk pengolahan data penjualan Zara
* Dataset bersih dan tervalidasi
* Dashboard visualisasi interaktif menggunakan **Kibana** untuk monitoring performa penjualan

---

## Dataset

Dataset yang digunakan merupakan **Zara Sales Dataset** yang diperoleh dari Kaggle:

[https://www.kaggle.com/datasets/braniac2000/zara-sales-dataset](https://www.kaggle.com/datasets/braniac2000/zara-sales-dataset)

Dataset ini berisi atribut utama sebagai berikut:

* `product_id` : ID unik produk
* `name` : Nama produk
* `product_category` : Kategori produk
* `terms` : Jenis atau tipe produk
* `section` : Segment produk (MAN / WOMAN)
* `price` : Harga produk
* `sales_volume` : Volume penjualan
* `promotion` : Status promosi
* `seasonal` : Penanda produk musiman
* `product_position` : Posisi penempatan produk
* `scraped_at` : Waktu pengambilan data

---

## Methodology

Tahapan yang dilakukan dalam project ini meliputi:

* Ekstraksi data dari PostgreSQL sebagai data source
* Transformasi data untuk pembersihan dan penyesuaian tipe data
* Validasi kualitas data menggunakan Great Expectations
* Load data ke Elasticsearch sebagai data warehouse
* Visualisasi data menggunakan Kibana untuk analisis performa penjualan

---

## Tech Stack

**Programming Languages:**

* Python
* SQL

**Libraries & Tools:**

* pandas
* psycopg2
* datetime
* apache-airflow
* airflow.operators.python (PythonOperator)
* elasticsearch (Elasticsearch, helpers)
* great_expectations

**Containerization:**

* Docker

**Databases:**

* PostgreSQL
* Elasticsearch

**Orchestration:**

* Apache Airflow

**Visualization:**

* Kibana

---

## Reference

Zara Sales Dataset:
[https://www.kaggle.com/datasets/braniac2000/zara-sales-dataset](https://www.kaggle.com/datasets/braniac2000/zara-sales-dataset)
