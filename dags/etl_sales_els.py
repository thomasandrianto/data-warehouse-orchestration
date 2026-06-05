from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
import pymysql

# ==========================================
# DATA CLEANSING HELPER
# ==========================================
def clean_and_standardize(row):
    """
    Cleans and standardizes sales data. 
    Implements branch-based city mapping as a fallback.
    Index: 0:kdlokasi, 1:nmlokasi, 2:kdsales, 3:sales, 4:kdcus, 5:nmcus, 6:hp, 7:kota, ...
    """
    row_list = list(row)
    
    kdlokasi = str(row_list[0]).strip().upper() if row_list[0] else ""
    nmcus = row_list[5]
    hp = row_list[6]
    kota = row_list[7]

    # 1. Handle missing Customer Name
    if nmcus is None or str(nmcus).strip() == "" or str(nmcus).upper() == "NULL":
        row_list[5] = "TANPA NAMA"
    else:
        row_list[5] = str(nmcus).strip().upper()

    # 2. Handle missing Phone Number
    if hp is None or str(hp).strip() == "" or str(hp).upper() == "NULL":
        row_list[6] = "TIDAK ADA DATA"
    else:
        row_list[6] = str(hp).strip()

    # 3. Handle missing City using Branch Mapping (fallback)
    if kota is None or str(kota).strip() == "" or str(kota).upper() == "NULL":
        branch_city_mapping = {
            "AES": "YOGYAKARTA",
            "PNB": "YOGYAKARTA",
            "YGY": "YOGYAKARTA",
            "PWT": "PURWOKERTO",
            "SLO": "SOLO",
            "SMG": "SEMARANG"
        }
        clean_kota = branch_city_mapping.get(kdlokasi, "YOGYAKARTA")
    else:
        clean_kota = str(kota).strip().upper()

    # 4. Standardize text inconsistencies
    if "JAKARTA TIMUR" in clean_kota:
        clean_kota = "JAKARTA TIMUR"
    elif clean_kota in ["KABUPATEN KENDAL", "KAB. KENDAL"]:
        clean_kota = "KAB.KENDAL"
    elif clean_kota in ["SEAMARANG", "SMG"]:
        clean_kota = "SEMARANG"
    elif clean_kota in ["UNGARA", "UNGARAN"]:
        clean_kota = "UNGARAN"
        
    row_list[7] = clean_kota
    return tuple(row_list)


# ==========================================
# AIRFLOW DAG DEFINITION
# ==========================================
default_args = {
    'owner': 'thomas_andrianto',
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='etl_sales_els_computer',
    default_args=default_args,
    description='ETL pipeline mapping branch-based city data',
    schedule=None,
    catchup=False,
) as dag:

    @task()
    def extract_and_transform_sales():
        start_date = '2023-01-01'
        end_date = '2024-01-01'
        
        query = """
        SELECT
            x.kdlokasi, x.nmlokasi, x.kdsales, x.sales, x.kdcus, x.nmcus, x.hp, x.kota, x.kddep,
            YEAR(x.doc_date) AS thn,
            MONTH(x.doc_date) AS bln,
            MONTHNAME(x.doc_date) AS bulan,
            SUM(x.total) AS omset,
            SUM(x.qty) AS qty
        FROM (
            SELECT
                a.doc_date, c.code AS kdlokasi, c.name AS nmlokasi, d.code AS kdsales, d.name AS sales,
                g.code AS kdcus, g.name AS nmcus, g.phone1 AS hp, g.city AS kota, f.code AS kddep, f.name AS nmdep,
                ((b.price - b.discount) * IF(a.doc_type = 32, b.qty, -b.qty)) AS subtot,
                (((100 - a.discount_percent) / 100) * ((b.price - b.discount) * IF(a.doc_type = 32, b.qty, -b.qty))) AS total,
                IF(a.doc_type = 32, b.qty, -b.qty) AS qty
            FROM dbtsalesdoc a
            JOIN dbtsalestrans b ON a.id = b.doc_id
            JOIN dbmlocation c ON a.loc_id = c.id
            JOIN dbmemployee d ON a.emp_id = d.id
            JOIN dbmitem e ON b.ite_id = e.id
            JOIN dbmdepartment f ON e.dep_id = f.id
            JOIN dbmpartner g ON a.par_id = g.id
            WHERE a.void = 0 AND a.doc_type IN (32,33)
              AND a.doc_date >= %s AND a.doc_date < %s
        ) x
        GROUP BY x.kdlokasi, x.nmlokasi, x.kdsales, x.sales, x.kdcus, x.nmcus, x.hp, x.kota, x.kddep,
                 YEAR(x.doc_date), MONTH(x.doc_date), MONTHNAME(x.doc_date)
        """
        
        # Connect using Airflow connection ID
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
                print("Extracting data from source...")
                cursor.execute(query, (start_date, end_date))
                raw_data = cursor.fetchall()
                print(f"Extracted {len(raw_data)} rows.")
                
                cleaned_data = [clean_and_standardize(row) for row in raw_data]
                return cleaned_data
        finally:
            conn.close()

    @task()
    def load_sales_to_dw(data_to_load):
        if not data_to_load:
            print("No data to process.")
            return

        insert_query = """
        INSERT INTO summary_sales_monthly 
            (kdlokasi, nmlokasi, kdsales, sales, kdcus, nmcus, hp, kota, kddep, thn, bln, bulan, omset, qty)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            nmlokasi = VALUES(nmlokasi),
            sales = VALUES(sales),
            nmcus = VALUES(nmcus),
            hp = VALUES(hp),
            kota = VALUES(kota),
            omset = VALUES(omset),
            qty = VALUES(qty);
        """
        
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
                print(f"Loading {len(data_to_load)} standardized rows to DW...")
                cursor.executemany(insert_query, data_to_load)
                print("Data load complete.")
        finally:
            conn.close()

    # Orchestration
    clean_sales_data = extract_and_transform_sales()
    load_sales_to_dw(clean_sales_data)