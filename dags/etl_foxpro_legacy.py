from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
import pymysql

# ==========================================
# CONFIG & HELPERS
# ==========================================
V_TAHUN = 2023
V_BULAN = 1 

def get_db_conn(conn_id):
    """Fetches connection details from Airflow metadata to avoid hardcoding."""
    conn = BaseHook.get_connection(conn_id)
    return pymysql.connect(
        host=conn.host, user=conn.login, password=conn.password,
        database=conn.schema, autocommit=True
    )

def get_clean_kota(kota, kdlokasi):
    if kota is None or str(kota).strip() == "" or str(kota).upper() == "NULL":
        mapping = {"AES": "YOGYAKARTA", "PNB": "YOGYAKARTA", "YGY": "YOGYAKARTA", "PWT": "PURWOKERTO", "SLO": "SOLO", "SMG": "SEMARANG"}
        return mapping.get(str(kdlokasi).strip().upper(), "YOGYAKARTA")
    clean = str(kota).strip().upper()
    if "JAKARTA TIMUR" in clean: return "JAKARTA TIMUR"
    if clean in ["KABUPATEN KENDAL", "KAB. KENDAL"]: return "KAB.KENDAL"
    if clean in ["SEAMARANG", "SMG"]: return "SEMARANG"
    if clean in ["UNGARA", "UNGARAN"]: return "UNGARAN"
    return clean

def get_jenis_dep(kode_dep):
    try:
        prefix = int(str(kode_dep)[:3])
        if prefix < 100: return 'PC'
        elif 100 <= prefix < 500: return 'NB'
        else: return 'SERVICE'
    except (ValueError, TypeError):
        return 'SERVICE'

default_args = {'owner': 'thomas_andrianto', 'start_date': datetime(2026, 1, 1), 'retries': 1, 'retry_delay': timedelta(minutes=2)}

with DAG(
    dag_id='etl_foxpro_legacy_system',
    default_args=default_args,
    description='Replikasi Otomatis Sistem ETL FoxPro ke Airflow',
    schedule=None, catchup=False,
) as dag:

    @task()
    def etl_fakta_departemen():
        query = """
        SELECT x.kdlokasi, x.nmlokasi, x.kdsales, x.sales, x.kddep, x.nmdep, x.kditem, x.nmitem, 
               YEAR(x.doc_date) AS thn, MONTH(x.doc_date) AS bln, MONTHNAME(x.doc_date) AS bulan, 
               SUM(x.total) AS omset, SUM(x.qty) AS qty
        FROM (
            SELECT a.doc_date, c.code AS kdlokasi, c.name AS nmlokasi, d.code AS kdsales, d.name AS sales, 
                   f.code AS kddep, f.name AS nmdep, e.code AS kditem, e.name AS nmitem,
                   (((100-a.discount_percent)/100)*((b.price-b.discount)* IF(a.doc_type=32,b.qty,0-b.qty))) AS total,
                   IF(a.doc_type=32,b.qty,0-b.qty) AS qty
            FROM dbtsalesdoc a
            JOIN dbtsalestrans b ON a.id=b.doc_id
            JOIN dbmlocation c ON a.loc_id=c.id
            JOIN dbmemployee d ON a.emp_id=d.id
            JOIN dbmitem e ON b.ite_id=e.id
            JOIN dbmdepartment f ON e.dep_id=f.id
            WHERE a.void=0 AND a.doc_type IN (32, 33) AND MONTH(a.doc_date) = %s AND YEAR(a.doc_date) = %s
        ) x
        GROUP BY x.kdlokasi, x.nmlokasi, x.kdsales, x.sales, x.kddep, x.nmdep, x.kditem, x.nmitem, thn, bln, bulan
        """
        src = get_db_conn('mysql_source')
        with src.cursor() as cur:
            cur.execute(query, (V_BULAN, V_TAHUN))
            rows = cur.fetchall()
        src.close()
        tgt = get_db_conn('mysql_target')
        with tgt.cursor() as cur:
            cur.execute("DELETE FROM fakta WHERE bln=%s AND thn=%s", (V_BULAN, V_TAHUN))
            cur.executemany("INSERT INTO fakta (kdlokasi, nmlokasi, kdsales, sales, kddep, nmdep, kditem, nmitem, thn, bln, bulan, omset, qty) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)", rows)
        tgt.close()

    @task()
    def etl_fakta_customer():
        query = """
        SELECT x.kdlokasi, x.nmlokasi, x.kdsales, x.sales, x.kdcus, x.nmcus, x.hp, x.kota, x.kddep, 
               YEAR(x.doc_date) AS thn, MONTH(x.doc_date) AS bln, MONTHNAME(x.doc_date) AS bulan, 
               SUM(x.total) AS omset, SUM(x.qty) AS qty
        FROM (
            SELECT a.doc_date, c.code AS kdlokasi, c.name AS nmlokasi, d.code AS kdsales, d.name AS sales, 
                   g.code AS kdcus, g.name AS nmcus, g.phone1 AS hp, g.city AS kota, f.code AS kddep, f.name AS nmdep,
                   (((100-a.discount_percent)/100)*((b.price-b.discount)* IF(a.doc_type=32,b.qty,0-b.qty))) AS total,
                   IF(a.doc_type=32,b.qty,0-b.qty) AS qty
            FROM dbtsalesdoc a
            JOIN dbtsalestrans b ON a.id=b.doc_id
            JOIN dbmlocation c ON a.loc_id=c.id
            JOIN dbmemployee d ON a.emp_id=d.id
            JOIN dbmitem e ON b.ite_id=e.id
            JOIN dbmdepartment f ON e.dep_id=f.id
            JOIN dbmpartner g ON a.par_id=g.id
            WHERE a.void=0 AND a.doc_type IN (32, 33) AND MONTH(a.doc_date) = %s AND YEAR(a.doc_date) = %s
        ) x
        GROUP BY x.kdlokasi, x.nmlokasi, x.kdsales, x.sales, x.kdcus, x.nmcus, x.hp, x.kota, x.kddep, thn, bln, bulan
        """
        src = get_db_conn('mysql_source')
        with src.cursor() as cur:
            cur.execute(query, (V_BULAN, V_TAHUN))
            raw_rows = cur.fetchall()
        src.close()
        
        cleaned = []
        for r in raw_rows:
            r_list = list(r)
            r_list[5] = "TANPA NAMA" if not r_list[5] or str(r_list[5]).upper() == "NULL" else str(r_list[5]).strip().upper()
            r_list[6] = "TIDAK ADA DATA" if not r_list[6] else str(r_list[6]).strip()
            r_list[7] = get_clean_kota(r_list[7], r_list[0])
            cleaned.append(tuple(r_list))

        tgt = get_db_conn('mysql_target')
        with tgt.cursor() as cur:
            cur.execute("DELETE FROM fakta2 WHERE bln=%s AND thn=%s", (V_BULAN, V_TAHUN))
            insert_sql = "INSERT INTO fakta2 (kdlokasi, nmlokasi, kdsales, sales, kdcus, nmcus, hp, kota, kddep, thn, bln, bulan, omset, qty) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON DUPLICATE KEY UPDATE nmcus=VALUES(nmcus), hp=VALUES(hp), kota=VALUES(kota), omset=omset+VALUES(omset), qty=qty+VALUES(qty);"
            cur.executemany(insert_sql, cleaned)
        tgt.close()

    @task()
    def sync_dim_departemen():
        tgt = get_db_conn('mysql_target')
        src = get_db_conn('mysql_source')
        with tgt.cursor() as t_cur:
            t_cur.execute("SELECT DISTINCT kddep FROM fakta WHERE kddep NOT IN (SELECT kode FROM departemen)")
            missing = t_cur.fetchall()
            for row in missing:
                kddep_baru = row[0]
                with src.cursor() as s_cur:
                    s_cur.execute("SELECT name FROM dbmdepartment WHERE code = %s", (kddep_baru,))
                    res = s_cur.fetchone()
                    nmdep_asli = res[0] if res else "DEPARTEMEN LAIN"
                t_cur.execute("INSERT INTO departemen(kode, nama, jenis) VALUES (%s, %s, %s)", (kddep_baru, nmdep_asli, get_jenis_dep(kddep_baru)))
        src.close(); tgt.close()

    @task()
    def etl_customer_detail():
        query = "SELECT doc_no, par_name, par_phone1, YEAR(doc_date) AS thn, MONTH(doc_date) AS bln FROM dbtsalesdoc WHERE MONTH(doc_date) = %s AND YEAR(doc_date) = %s"
        src = get_db_conn('mysql_source')
        with src.cursor() as cur:
            cur.execute(query, (V_BULAN, V_TAHUN))
            rows = cur.fetchall()
        src.close()
        tgt = get_db_conn('mysql_target')
        with tgt.cursor() as cur:
            cur.execute("DELETE FROM customer WHERE bln=%s AND thn=%s", (V_BULAN, V_TAHUN))
            cur.executemany("INSERT INTO customer (doc_no, par_name, par_phone1, thn, bln) VALUES (%s, %s, %s, %s, %s)", rows)
        tgt.close()

    # Orchestration
    task_fakta = etl_fakta_departemen()
    task_fakta2 = etl_fakta_customer()
    task_sync_dep = sync_dim_departemen()
    task_cust = etl_customer_detail()

    task_fakta >> task_fakta2 >> task_sync_dep >> task_cust