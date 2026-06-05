from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
import pymysql

# Helper Function to standardize sales item data
def clean_item_sales(row):
    """Standardizes sales item fields, handling nulls and whitespace."""
    row_list = list(row)
    
    lokasi = row_list[0]
    kode_partner = row_list[1]
    nama_partner = row_list[2]
    
    # Standardize partner data for retail/cash transactions
    if kode_partner is None or str(kode_partner).strip() == "" or str(kode_partner).upper() == "NULL":
        row_list[1] = "CASH"
        
    if nama_partner is None or str(nama_partner).strip() == "" or str(nama_partner).upper() == "NULL":
        row_list[2] = "PELANGGAN CASH"
    else:
        row_list[2] = str(nama_partner).strip().upper()

    # Standardize location
    if lokasi is None or str(lokasi).strip() == "":
        row_list[0] = "YOGYAKARTA"
    else:
        row_list[0] = str(lokasi).strip().upper()

    return tuple(row_list)

default_args = {
    'owner': 'thomas_andrianto',
    'start_date': datetime(2026, 5, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='etl_item_sales_daily_els',
    default_args=default_args,
    description='Daily ETL pipeline for item sales per partner',
    schedule=None,
    catchup=False,
) as dag:

    @task()
    def extract_and_transform_daily():
        # Set date filter range
        start_date = '2026-05-01'
        end_date = '2026-06-01'
        
        query = """
        SELECT
            d.name AS lokasi,
            c.code AS kode,
            c.name AS partner,
            a.ite_code,
            a.ite_name,
            DATE(b.doc_date) AS tgl,
            SUM((a.qty * a.price) - a.discount_amount) AS total_amount,
            SUM(a.qty) AS total_qty
        FROM dbtsalestrans a
        JOIN dbtsalesdoc b ON a.doc_id = b.id
        JOIN dbmpartner c ON b.par_id = c.id
        JOIN dbmlocation d ON b.loc_id = d.id
        WHERE b.doc_no LIKE 'JL%%'
          AND b.doc_date >= %s 
          AND b.doc_date < %s
        GROUP BY d.name, c.code, c.name, a.ite_code, a.ite_name, DATE(b.doc_date)
        HAVING SUM((a.qty * a.price) - a.discount_amount) > 0
        """
        
        # Fetch connection from Airflow Connections
        conn_meta = BaseHook.get_connection('mysql_source')
        conn = pymysql.connect(
            host=conn_meta.host,
            user=conn_meta.login,
            password=conn_meta.password,
            database=conn_meta.schema,
            autocommit=True
        )
        
        try:
            with conn.cursor() as cursor:
                print(f"Extracting daily item data from {start_date} to {end_date}...")
                cursor.execute(query, (start_date, end_date))
                raw_data = cursor.fetchall()
                print(f"Successfully extracted {len(raw_data)} transaction rows.")
                
                cleaned_data = [clean_item_sales(row) for row in raw_data]
                return cleaned_data
        finally:
            conn.close()

    @task()
    def load_daily_to_dw(data_to_load):
        if not data_to_load:
            print("No data available to load.")
            return

        insert_query = """
        INSERT INTO summary_item_sales_daily 
            (lokasi, kode, partner, ite_code, ite_name, tgl, total_amount, total_qty)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            partner = VALUES(partner),
            ite_name = VALUES(ite_name),
            total_amount = VALUES(total_amount),
            total_qty = VALUES(total_qty);
        """
        
        # Fetch connection from Airflow Connections
        conn_meta = BaseHook.get_connection('mysql_target')
        conn = pymysql.connect(
            host=conn_meta.host,
            user=conn_meta.login,
            password=conn_meta.password,
            database=conn_meta.schema,
            autocommit=True
        )
        
        try:
            with conn.cursor() as cursor:
                print(f"Loading {len(data_to_load)} rows into summary_item_sales_daily...")
                cursor.executemany(insert_query, data_to_load)
                print("Bulk insert completed successfully.")
        finally:
            conn.close()

    # Orchestration Flow
    daily_sales_data = extract_and_transform_daily()
    load_daily_to_dw(daily_sales_data)