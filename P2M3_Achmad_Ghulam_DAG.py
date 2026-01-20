"""
=================================================
Milestone 3

Nama  : Achmad Ghulam Habib Alwidani
Batch : FTDS-034-HCK

Program ini dibuat untuk membangun pipeline ETL terotomasi menggunakan
Apache Airflow. Pipeline ini melakukan ekstraksi data penjualan Zara
dari PostgreSQL, transformasi data untuk pembersihan dan penyesuaian
tipe data, serta load data ke Elasticsearch untuk keperluan analisis
dan visualisasi menggunakan Kibana.
=================================================
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import psycopg2
from elasticsearch import Elasticsearch, helpers


default_args = {
    'owner': 'Achmad_Ghulam',
    'start_date': datetime(2024, 11, 1),
    'retries': 1
}

RAW_PATH = '/opt/airflow/dags/P2M3_Achmad_Ghulam_data_raw.csv'
CLEAN_PATH = '/opt/airflow/dags/P2M3_Achmad_Ghulam_data_clean.csv'
ES_INDEX = 'milestone3'

# EXTRACT
def extract():
    """
    Fungsi ini digunakan untuk mengekstrak data penjualan Zara dari
    database PostgreSQL dan menyimpannya dalam bentuk file CSV mentah.

    Output:
    - File CSV data mentah hasil ekstraksi dari PostgreSQL
    """
    conn = psycopg2.connect(
        host="postgres",
        port="5432",
        database="milestone3",
        user="airflow",
        password="airflow"
    )

    df = pd.read_sql("SELECT * FROM table_m3", conn)
    conn.close()

    df.to_csv(RAW_PATH, index=False)
    print(f"[EXTRACT] {len(df)} rows saved")

# TRANSFORM
def transform():
    """
    Fungsi ini digunakan untuk melakukan proses transformasi data,
    meliputi penghapusan duplikasi, normalisasi nama kolom, penyesuaian
    tipe data, serta pembersihan nilai kosong agar data siap untuk
    dimuat ke Elasticsearch.
    """
    df = pd.read_csv(RAW_PATH)

    df = df.drop_duplicates()

    df.columns = (
        df.columns.str.lower()
        .str.strip()
        .str.replace(' ', '_')
        .str.replace('-', '_')
        .str.replace('?', '', regex=False)
    )

    # TEXT
    text_cols = [
        'product_position','product_category','brand','url','sku',
        'name','description','currency','terms','section'
    ]
    for c in text_cols:
        if c in df.columns:
            df[c] = df[c].fillna('Unknown').astype(str)

    # NUMERIC
    for c in ['sales_volume','price','product_id']:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors='coerce')

    # BOOLEAN 
    for c in ['promotion','seasonal']:
        if c in df.columns:
            df[c] = (
                df[c].astype(str).str.upper()
                .map({'Y':True,'YES':True,'1':True,
                      'N':False,'NO':False,'0':False})
                .fillna(False)
            )

    # DATE 
    if 'scraped_at' in df.columns:
        df['scraped_at'] = (
            pd.to_datetime(df['scraped_at'], errors='coerce')
            .dt.strftime('%Y-%m-%dT%H:%M:%S')
        )

    # VALIDASI ID
    df = df.dropna(subset=['product_id'])
    df = df.drop_duplicates(subset=['product_id'])

    df.to_csv(CLEAN_PATH, index=False)
    print(f"[TRANSFORM] {len(df)} rows clean & ready")


# LOAD
def load():
    """
    Fungsi ini digunakan untuk memuat data hasil transformasi ke
    Elasticsearch. Data dimasukkan ke index dengan product_id sebagai
    document ID agar proses load bersifat idempotent dan tidak terjadi
    duplikasi data.
    """
    df = pd.read_csv(CLEAN_PATH)

    es = Elasticsearch("http://elasticsearch:9200")

    def gen_actions(df):
        for _, row in df.iterrows():
            doc = row.where(pd.notnull(row), None).to_dict()

            yield {
                "_index": ES_INDEX,
                "_id": str(row["product_id"]),  
                "_source": doc
            }

    helpers.bulk(
        es,
        gen_actions(df),
        raise_on_error=False,
        request_timeout=60
    )
    print("[LOAD] Data successfully indexed")

# DAG
with DAG(
    dag_id='P2M3_Achmad_Ghulam_DAG',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:

    extract_task = PythonOperator(task_id='extract', python_callable=extract)
    transform_task = PythonOperator(task_id='transform', python_callable=transform)
    load_task = PythonOperator(task_id='load', python_callable=load)

    extract_task >> transform_task >> load_task


