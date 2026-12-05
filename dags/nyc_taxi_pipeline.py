import os
from datetime import datetime, timedelta
import psycopg2
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "amin",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def verifier_fichier_raw():
    raw_dir = "/opt/airflow/data/raw"
    if not os.path.exists(raw_dir):
        raise FileNotFoundError(f"Dossier introuvable dans le conteneur : {raw_dir}")
    fichiers = os.listdir(raw_dir)
    print("Fichiers trouvés dans /opt/airflow/data/raw :", fichiers)
    if not fichiers:
        raise ValueError("Le dossier /opt/airflow/data/raw est vide !")


def load_dwh_silver():
    conn = BaseHook.get_connection("postgres_nyc_taxi")
    pg_conn = psycopg2.connect(
        host=conn.host,
        port=conn.port or 5432,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password,
    )

    with pg_conn:
        with pg_conn.cursor() as cur:
            # 1. Vider fact_trips pour éviter les doublons à chaque exécution
            cur.execute("TRUNCATE TABLE dwh.fact_trips RESTART IDENTITY;")

            # 2. Charger les tables de Dimensions (Silver)
            cur.execute("""
                INSERT INTO dwh.dim_vendor (vendor_id, vendor_name)
                SELECT DISTINCT "VendorID"::INT,
                    CASE "VendorID"::INT
                        WHEN 1 THEN 'Creative Mobile Technologies'
                        WHEN 2 THEN 'VeriFone Inc.'
                        ELSE 'Unknown'
                    END
                FROM public.nyc_taxi_dw
                WHERE "VendorID" IS NOT NULL
                ON CONFLICT (vendor_id) DO NOTHING;
            """)

            cur.execute("""
                INSERT INTO dwh.dim_ratecode (ratecode_id, ratecode_description)
                SELECT DISTINCT "RatecodeID"::INT,
                    CASE "RatecodeID"::INT
                        WHEN 1 THEN 'Standard rate'
                        WHEN 2 THEN 'JFK'
                        WHEN 3 THEN 'Newark'
                        WHEN 4 THEN 'Nassau or Westchester'
                        WHEN 5 THEN 'Negotiated fare'
                        WHEN 6 THEN 'Group ride'
                        ELSE 'Unknown'
                    END
                FROM public.nyc_taxi_dw
                WHERE "RatecodeID" IS NOT NULL
                ON CONFLICT (ratecode_id) DO NOTHING;
            """)

            cur.execute("""
                INSERT INTO dwh.dim_payment (payment_type_id, payment_description)
                SELECT DISTINCT payment_type,
                    CASE payment_type
                        WHEN 1 THEN 'Credit card'
                        WHEN 2 THEN 'Cash'
                        WHEN 3 THEN 'No charge'
                        WHEN 4 THEN 'Dispute'
                        WHEN 5 THEN 'Unknown'
                        WHEN 6 THEN 'Voided trip'
                        ELSE 'Other'
                    END
                FROM public.nyc_taxi_dw
                WHERE payment_type IS NOT NULL
                ON CONFLICT (payment_type_id) DO NOTHING;
            """)

            cur.execute("""
                INSERT INTO dwh.dim_zone (location_id, borough, zone_name, service_zone)
                SELECT DISTINCT "PULocationID", "Borough", "Zone", service_zone
                FROM public.nyc_taxi_dw
                WHERE "PULocationID" IS NOT NULL
                ON CONFLICT (location_id) DO NOTHING;
            """)

            # Sécurité pour les DOLocationID qui ne seraient pas encore dans dim_zone
            cur.execute("""
                INSERT INTO dwh.dim_zone (location_id, borough, zone_name, service_zone)
                SELECT DISTINCT "DOLocationID", 'Unknown', 'Unknown', 'Unknown'
                FROM public.nyc_taxi_dw
                WHERE "DOLocationID" IS NOT NULL
                ON CONFLICT (location_id) DO NOTHING;
            """)

            # 3. Charger la table de faits fact_trips (Silver) depuis Bronze
            cur.execute("""
                INSERT INTO dwh.fact_trips (
                    vendor_id, pickup_datetime, dropoff_datetime,
                    pu_location_id, do_location_id, ratecode_id, payment_type_id,
                    store_and_fwd_flag, passenger_count, trip_distance,
                    trip_duration_minutes, fare_amount, extra, mta_tax,
                    tip_amount, tolls_amount, improvement_surcharge,
                    congestion_surcharge, airport_fee, cbd_congestion_fee, total_amount
                )
                SELECT
                    "VendorID"::INT,
                    tpep_pickup_datetime,
                    tpep_dropoff_datetime,
                    "PULocationID",
                    "DOLocationID",
                    "RatecodeID"::INT,
                    payment_type,
                    store_and_fwd_flag,
                    passenger_count::INT,
                    trip_distance,
                    ROUND((EXTRACT(EPOCH FROM (tpep_dropoff_datetime - tpep_pickup_datetime)) / 60.0)::NUMERIC, 2),
                    fare_amount,
                    extra,
                    mta_tax,
                    tip_amount,
                    tolls_amount,
                    improvement_surcharge,
                    congestion_surcharge,
                    "Airport_fee",
                    cbd_congestion_fee,
                    total_amount
                FROM public.nyc_taxi_dw;
            """)

            cur.execute("SELECT COUNT(*) FROM dwh.fact_trips;")
            total = cur.fetchone()[0]
            print(f"Silver (dwh.fact_trips) chargé avec succès : {total} lignes !")

    pg_conn.close()


def verifier_datamart():
    conn = BaseHook.get_connection("postgres_nyc_taxi")
    pg_conn = psycopg2.connect(
        host=conn.host,
        port=conn.port or 5432,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password,
    )
    vues = [
        "datamart.vw_kpi_global",
        "datamart.vw_hourly_demand",
        "datamart.vw_zone_performance",
        "datamart.vw_payment_and_rates",
    ]
    with pg_conn:
        with pg_conn.cursor() as cur:
            for vue in vues:
                cur.execute(f"SELECT COUNT(*) FROM {vue};")
                count = cur.fetchone()[0]
                print(f"{vue} -> {count} lignes")
    pg_conn.close()


with DAG(
    dag_id="nyc_taxi_pipeline",
    default_args=default_args,
    description="Orchestration Medallion NYC TLC Yellow Taxi (Raw -> Bronze Talend -> Silver DWH -> Gold Datamart)",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["nyc-taxi", "data-engineering", "medallion", "talend"],
) as dag:

    t1_check_raw = PythonOperator(
        task_id="verifier_fichier_raw",
        python_callable=verifier_fichier_raw,
    )

    t2_run_talend = BashOperator(
        task_id="run_talend_etl",
        bash_command='bash /opt/airflow/talend_jobs/FIlecsv/FIlecsv_run.sh && echo "Talend OK"',
    )

    t3_load_silver = PythonOperator(
        task_id="load_dwh_silver",
        python_callable=load_dwh_silver,
    )

    t4_check_datamart = PythonOperator(
        task_id="verifier_datamart",
        python_callable=verifier_datamart,
    )

    t1_check_raw >> t2_run_talend >> t3_load_silver >> t4_check_datamart