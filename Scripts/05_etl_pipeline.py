#!/usr/bin/env python3
"""
etl_fleetlogix_prod.py

Pipeline ETL de producción: PostgreSQL (operacional) -> Snowflake (Data Warehouse)
- Extracción incremental diaria
- Transformación: métricas, SCD Type 2 (dimensiones), checks de calidad
- Carga: staging + MERGE (dimensiones) + INSERT (hechos)
- Logging y scheduler (schedule). También puede ejecutarse una sola vez (--run-once)

Dependencias:
pip install psycopg2-binary pandas snowflake-connector-python snowflake-connector-python[pandas] schedule python-dotenv tqdm
"""

import os
import sys
import time
import json
import logging
import traceback
from datetime import datetime, timedelta

import pandas as pd
from tqdm import tqdm

import psycopg2
from sqlalchemy import create_engine, text

import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

import schedule
from dotenv import load_dotenv

# ---------------------------
# CONFIG: leer de entorno (recomendado) o editar aquí
# ---------------------------
load_dotenv()  # opcional .env

PG_HOST = os.getenv("PG_HOST", "localhost")            # p.ej. localhost o RDS endpoint
PG_PORT = int(os.getenv("PG_PORT", 5432))
PG_DATABASE = os.getenv("PG_DATABASE", "fleetlogix")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "1234")

SF_ACCOUNT = os.getenv("SF_ACCOUNT", "MUNWHGR-BJ78316")
SF_USER = os.getenv("SF_USER", "TOBIASDAGRAVA")
SF_PASSWORD = os.getenv("SF_PASSWORD", "uU8cS6p4vvRb9CG")
SF_WAREHOUSE = os.getenv("SF_WAREHOUSE", "FLEETLOGIX_WH")
SF_DATABASE = os.getenv("SF_DATABASE", "FLEETLOGIX_DW")
SF_SCHEMA = os.getenv("SF_SCHEMA", "ANALYTICS")
SF_ROLE = os.getenv("SF_ROLE", "ACCOUNTADMIN")

# ETL behavior
DAILY_LOOKBACK_DAYS = int(os.getenv("DAILY_LOOKBACK_DAYS", 1))  # extraer registros de N días atrás para seguridad
BATCH_SIZE = int(os.getenv("BATCH_SIZE", 5000))                # para particionar en cargas si hace falta
MAX_RETRIES = 3
RETRY_SLEEP_SECONDS = 30

# Logging config
LOGFILE = os.getenv("ETL_LOGFILE", "etl_fleetlogix.log")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOGFILE),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("etl_fleetlogix")

# ---------------------------
# Helpers de conexión
# ---------------------------
def get_pg_engine():
    conn_str = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DATABASE}"
    engine = create_engine(conn_str, pool_pre_ping=True)
    return engine

def get_sf_conn():
    ctx = snowflake.connector.connect(
        user=SF_USER,
        password=SF_PASSWORD,
        account=SF_ACCOUNT,
        warehouse=SF_WAREHOUSE,
        database=SF_DATABASE,
        schema=SF_SCHEMA,
        role=SF_ROLE,
        client_session_keep_alive=True
    )
    return ctx

# ---------------------------
# Estado ETL: tabla en Snowflake para controlar incrementalidad
# Si no existe, la creamos
# ---------------------------
def ensure_etl_state_table(sf_conn):
    cur = sf_conn.cursor()
    try:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS etl_state (
                job_name STRING PRIMARY KEY,
                last_processed_date DATE,
                last_run_ts TIMESTAMP_NTZ
            );
        """)
        sf_conn.commit()
    finally:
        cur.close()

def get_last_processed_date(sf_conn, job_name="fact_deliveries_daily"):
    cur = sf_conn.cursor()
    try:
        cur.execute("SELECT last_processed_date FROM etl_state WHERE job_name = %s", (job_name,))
        row = cur.fetchone()
        if row and row[0]:
            return row[0]
        return None
    finally:
        cur.close()

def update_last_processed_date(sf_conn, job_name, last_date):
    cur = sf_conn.cursor()
    try:
        cur.execute("""
            MERGE INTO etl_state t
            USING (SELECT %s AS job_name, %s::date AS last_processed_date, CURRENT_TIMESTAMP() AS last_run_ts) src
            ON t.job_name = src.job_name
            WHEN MATCHED THEN UPDATE SET last_processed_date = src.last_processed_date, last_run_ts = src.last_run_ts
            WHEN NOT MATCHED THEN INSERT (job_name, last_processed_date, last_run_ts) VALUES (src.job_name, src.last_processed_date, src.last_run_ts);
        """, (job_name, last_date))
        sf_conn.commit()
    finally:
        cur.close()

# ---------------------------
# Extraer desde PostgreSQL (incremental)
# ---------------------------
def extract_from_postgres(target_date):
    """
    Extrae todas las entregas (y datos relacionados mínimos) para la fecha target_date.
    Retorna un DataFrame con los campos necesarios.
    """
    logger.info("Conectando a PostgreSQL para extraer datos...")
    engine = get_pg_engine()
    date_str = target_date.isoformat()
    query = f"""
    SELECT
        del.delivery_id,
        del.trip_id,
        t.vehicle_id,
        t.driver_id,
        t.route_id,
        del.customer_id,
        del.scheduled_datetime,
        del.delivered_datetime,
        del.package_weight_kg,
        COALESCE(t.distance_km, del.distance_km) AS distance_km,
        COALESCE(t.fuel_consumed_liters, del.fuel_consumed_liters) AS fuel_consumed_liters,
        del.delivery_status,
        del.created_at
    FROM deliveries del
    LEFT JOIN trips t ON del.trip_id = t.trip_id
    WHERE DATE(del.delivered_datetime) BETWEEN :start_date AND :end_date
      AND del.delivery_status = 'delivered'
    """
    # safe range: target_date - BACKLOOK .. target_date
    start_date = (target_date - timedelta(days=DAILY_LOOKBACK_DAYS)).isoformat()
    end_date = target_date.isoformat()
    logger.info(f"Ejecutando query sobre rango {start_date} -> {end_date}")
    with engine.connect() as conn:
        df = pd.read_sql(text(query), conn, params={"start_date": start_date, "end_date": end_date})
    logger.info(f"Extracción finalizada: {len(df)} filas.")
    return df

# ---------------------------
# Transformaciones y Calidad
# ---------------------------
def transform_dataframe(df):
    """
    - Calcula métricas:
        delivery_duration_minutes, delay_minutes, is_on_time,
        deliveries_per_hour (approx), fuel_efficiency_km_per_liter, revenue, cost
    - Filtra datos inválidos
    - Normaliza columnas y tipos
    """
    if df.empty:
        return df

    # Ensure datetimes
    df['scheduled_datetime'] = pd.to_datetime(df['scheduled_datetime'])
    df['delivered_datetime'] = pd.to_datetime(df['delivered_datetime'])
    # delivery duration in minutes
    df['delivery_duration_minutes'] = (df['delivered_datetime'] - df['scheduled_datetime']).dt.total_seconds() / 60.0
    # If negative durations: mark for reject
    # quality: remove negative durations
    invalid_dur = df[df['delivery_duration_minutes'] < 0]
    if not invalid_dur.empty:
        logger.warning(f"Se encontraron {len(invalid_dur)} filas con duration negativa; serán descartadas.")
        df = df[df['delivery_duration_minutes'] >= 0]

    # delay (minutes) = positive part of duration
    df['delay_minutes'] = df['delivery_duration_minutes'].apply(lambda x: max(x, 0))
    df['is_on_time'] = df['delay_minutes'] == 0

    # efficiency
    df['fuel_efficiency_km_per_liter'] = df.apply(
        lambda r: (r['distance_km'] / r['fuel_consumed_liters']) if r['fuel_consumed_liters'] and r['fuel_consumed_liters'] > 0 else None,
        axis=1
    )
    # revenue & cost - example formulas (replace by business rules)
    df['revenue_per_delivery'] = (df['distance_km'] * 0.75).round(2)
    df['cost_per_delivery'] = (df['fuel_consumed_liters'] * 1.8).round(2)
    # deliveries per hour: approximate as 60 / avg duration (for this delivery it's 1/(duration hours))
    df['deliveries_per_hour'] = df['delivery_duration_minutes'].apply(lambda x: round(60.0/x, 2) if x > 0 else 0)

    # derive date_key and time_key for DW
    df['date_key'] = df['delivered_datetime'].dt.strftime('%Y%m%d').astype(int)
    df['scheduled_time_key'] = df['scheduled_datetime'].dt.strftime('%H%M').astype(int)
    df['delivered_time_key'] = df['delivered_datetime'].dt.strftime('%H%M').astype(int)

    # cast/normalize column names to match DIM/FACT table columns
    df = df.rename(columns={
        'delivery_id': 'delivery_id',
        'trip_id': 'trip_id',
        'vehicle_id': 'vehicle_id',
        'driver_id': 'driver_id',
        'route_id': 'route_id',
        'customer_id': 'customer_id',
        'package_weight_kg': 'package_weight_kg',
        'distance_km': 'distance_km',
        'fuel_consumed_liters': 'fuel_consumed_liters',
        'delivery_status': 'delivery_status'
    })

    # etl metadata
    df['etl_batch_id'] = int(datetime.utcnow().timestamp())
    df['etl_timestamp'] = datetime.utcnow()

    logger.info("Transformación completada.")
    return df

# ---------------------------
# Upsert dimensiones (SCD Type 2 minimal) in Snowflake
# Approach:
# 1) Write incoming dim rows to a staging table in Snowflake using write_pandas
# 2) MERGE staging -> dim_table:
#    - If matched and attributes changed -> set is_current=false on old row and insert new row
#    - If not matched -> insert new row
# This function gives an example for dim_vehicle and dim_driver. You must adapt columns.
# ---------------------------
def upsert_dim_table(sf_conn, df_dim, dim_table_name, natural_key_col, columns_list):
    """
    df_dim: pandas DataFrame with natural_key_col plus attributes columns_list
    dim_table_name: e.g., "dim_vehicle"
    natural_key_col: e.g., "vehicle_id"
    columns_list: list of attribute columns (strings) excluding surrogate key
    """
    if df_dim.empty:
        logger.info(f"No hay filas para upsert en {dim_table_name}")
        return

    tmp_table = f"TEMP_{dim_table_name.upper()}_{int(time.time())}"
    logger.info(f"Cargando staging para {dim_table_name} -> {tmp_table} ({len(df_dim)} filas)")

    # write to temp table
    success, nchunks, nrows, _ = write_pandas(sf_conn, df_dim[ [natural_key_col] + columns_list ], tmp_table.upper())
    if not success:
        raise RuntimeError(f"write_pandas falló para {tmp_table}")

    # Build MERGE statement - generic pattern
    # Note: requires columns exist in dim table. Attributes comparison simplified: compare concatenated hash
    attr_cmp = " OR ".join([f"src.{c} <> tgt.{c}" for c in columns_list])
    insert_cols = ", ".join([natural_key_col] + columns_list + ["effective_from", "is_current"])
    insert_vals = ", ".join([f"src.{c}" for c in [natural_key_col] + columns_list] + ["CURRENT_TIMESTAMP()", "TRUE"])

    merge_sql = f"""
    MERGE INTO {dim_table_name} tgt
    USING {tmp_table.upper()} src
      ON tgt.{natural_key_col} = src.{natural_key_col} AND tgt.is_current = TRUE
    WHEN MATCHED AND ({attr_cmp}) THEN
      UPDATE SET effective_to = CURRENT_TIMESTAMP(), is_current = FALSE
    WHEN NOT MATCHED THEN
      INSERT ({insert_cols}) VALUES ({insert_vals});
    """

    cur = sf_conn.cursor()
    try:
        logger.info(f"Ejecutando MERGE para {dim_table_name}")
        cur.execute(merge_sql)
        sf_conn.commit()
        logger.info(f"MERGE completado para {dim_table_name}")
    finally:
        cur.close()

    # opcional: drop temp table
    cur = sf_conn.cursor()
    try:
        cur.execute(f"DROP TABLE IF EXISTS {tmp_table.upper()}")
        sf_conn.commit()
    finally:
        cur.close()


# ---------------------------
# Cargar hechos: staging -> fact_deliveries
# ---------------------------
def load_facts_to_snowflake(sf_conn, df_facts):
    if df_facts.empty:
        logger.info("No hay hechos para cargar.")
        return

    # Map natural keys to surrogate keys in dimensions:
    # For production, dim tables should be populated; here we attempt to lookup current keys
    cur = sf_conn.cursor()
    try:
        # get mapping driver_id -> driver_key
        cur.execute("SELECT driver_id, driver_key FROM dim_driver WHERE is_current = TRUE")
        driver_map = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute("SELECT vehicle_id, vehicle_key FROM dim_vehicle WHERE is_current = TRUE")
        vehicle_map = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute("SELECT route_id, route_key FROM dim_route WHERE is_current = TRUE")
        route_map = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute("SELECT customer_id, customer_key FROM dim_customer WHERE is_current = TRUE")
        customer_map = {r[0]: r[1] for r in cur.fetchall()}
    finally:
        cur.close()

    # Map keys; if missing, set None (you should decide to create dims prior or mark)
    df_facts['driver_key'] = df_facts['driver_id'].map(driver_map).astype('Int64')
    df_facts['vehicle_key'] = df_facts['vehicle_id'].map(vehicle_map).astype('Int64')
    df_facts['route_key'] = df_facts['route_id'].map(route_map).astype('Int64')
    df_facts['customer_key'] = df_facts['customer_id'].map(customer_map).astype('Int64')

    # Prepare staging table name
    staging_table = f"STG_FACT_DELIVERIES_{int(time.time())}"
    logger.info(f"Cargando staging facts en {staging_table} con {len(df_facts)} filas")

    # Select columns for staging consistent with fact_deliveries
    df_stage = df_facts[[
        'delivery_id', 'trip_id', 'date_key', 'scheduled_time_key', 'delivered_time_key',
        'vehicle_key', 'driver_key', 'route_key', 'customer_key',
        'package_weight_kg', 'distance_km', 'fuel_consumed_liters',
        'delivery_duration_minutes', 'delay_minutes',
        'deliveries_per_hour', 'fuel_efficiency_km_per_liter',
        'cost_per_delivery', 'revenue_per_delivery',
        'is_on_time', 'delivery_status', 'etl_batch_id', 'etl_timestamp'
    ]].copy()

    # write staging table
    success, nchunks, nrows, _ = write_pandas(sf_conn, df_stage, staging_table)
    if not success:
        raise RuntimeError("Error writing staging facts to Snowflake")

    # Insert into fact_deliveries from staging (simple INSERT: avoids duplicate handling complexity here)
    cur = sf_conn.cursor()
    try:
        insert_sql = f"""
        INSERT INTO fact_deliveries (
            delivery_id, trip_id, date_key, scheduled_time_key, delivered_time_key,
            vehicle_key, driver_key, route_key, customer_key,
            package_weight_kg, distance_km, fuel_consumed_liters,
            delivery_time_minutes, delay_minutes,
            deliveries_per_hour, fuel_efficiency_km_per_liter,
            cost_per_delivery, revenue_per_delivery,
            is_on_time, delivery_status, etl_batch_id, etl_timestamp
        )
        SELECT
            delivery_id, trip_id, date_key, scheduled_time_key, delivered_time_key,
            vehicle_key, driver_key, route_key, customer_key,
            package_weight_kg, distance_km, fuel_consumed_liters,
            delivery_duration_minutes, delay_minutes,
            deliveries_per_hour, fuel_efficiency_km_per_liter,
            cost_per_delivery, revenue_per_delivery,
            is_on_time, delivery_status, etl_batch_id, etl_timestamp
        FROM {staging_table}
        ;
        """
        cur.execute(insert_sql)
        sf_conn.commit()
        logger.info("Insert a fact_deliveries completado.")
    finally:
        cur.close()

    # drop staging table
    cur = sf_conn.cursor()
    try:
        cur.execute(f"DROP TABLE IF EXISTS {staging_table}")
        sf_conn.commit()
    finally:
        cur.close()

# ---------------------------
# ETL Orquestador
# ---------------------------
def run_etl_for_date(target_date):
    """
    Ejecuta ETL para target_date (date object).
    """
    logger.info(f"==== Iniciando ETL para fecha {target_date} ====")
    sf_conn = None
    try:
        # 1) Ensure state table
        sf_conn = get_sf_conn()
        ensure_etl_state_table(sf_conn)

        # 2) Extract
        df_raw = extract_from_postgres(target_date)
        if df_raw.empty:
            logger.info("No hay datos a procesar para la fecha.")
            update_last_processed_date(sf_conn, "fact_deliveries_daily", target_date)
            return

        # 3) Transform
        df_trans = transform_dataframe(df_raw)

        # 4) Upsert dimensions - create minimal df for dims (vehicle, driver, route, customer)
        # Vehicle
        df_veh = df_trans[['vehicle_id']].drop_duplicates().assign(
            license_plate=None, vehicle_type=None, capacity_kg=None, fuel_type=None,
            acquisition_date=None, age_months=None, status=None, last_maintenance_date=None,
            valid_from=datetime.utcnow().date(), valid_to=None, is_current=True
        )
        upsert_dim_table(sf_conn, df_veh, "dim_vehicle", "vehicle_id",
                         ["license_plate", "vehicle_type", "capacity_kg", "fuel_type",
                          "acquisition_date", "age_months", "status", "last_maintenance_date"])

        # Driver
        df_drv = df_trans[['driver_id']].drop_duplicates().assign(
            employee_code=None, full_name=None, license_number=None, license_expiry=None,
            phone=None, hire_date=None, experience_months=None, status=None, performance_category=None,
            valid_from=datetime.utcnow().date(), valid_to=None, is_current=True
        )
        upsert_dim_table(sf_conn, df_drv, "dim_driver", "driver_id",
                         ["employee_code", "full_name", "license_number", "license_expiry",
                          "phone", "hire_date", "experience_months", "status", "performance_category"])

        # Route
        df_route = df_trans[['route_id']].drop_duplicates().assign(
            route_code=None, origin_city=None, destination_city=None, distance_km=None,
            estimated_duration_hours=None, toll_cost=None, difficulty_level=None, route_type=None,
            valid_from=datetime.utcnow().date(), valid_to=None, is_current=True
        )
        upsert_dim_table(sf_conn, df_route, "dim_route", "route_id",
                         ["route_code", "origin_city", "destination_city", "distance_km",
                          "estimated_duration_hours", "toll_cost", "difficulty_level", "route_type"])

        # Customer
        df_cust = df_trans[['customer_id']].drop_duplicates().assign(
            customer_name=None, customer_type=None, city=None, first_delivery_date=None,
            total_deliveries=None, customer_category=None, valid_from=datetime.utcnow().date(),
            valid_to=None, is_current=True
        )
        upsert_dim_table(sf_conn, df_cust, "dim_customer", "customer_id",
                         ["customer_name", "customer_type", "city", "first_delivery_date",
                          "total_deliveries", "customer_category"])

        # 5) Load facts
        load_facts_to_snowflake(sf_conn, df_trans)

        # 6) Update ETL state
        update_last_processed_date(sf_conn, "fact_deliveries_daily", target_date)
        logger.info(f"ETL completado con éxito para {target_date}")

    except Exception as e:
        logger.error("Error en ETL: " + str(e))
        logger.error(traceback.format_exc())
        raise
    finally:
        if sf_conn:
            sf_conn.close()

# ---------------------------
# Scheduler / CLI
# ---------------------------
def main(run_once=False, target_date=None):
    if run_once:
        td = target_date or (datetime.utcnow().date() - timedelta(days=1))
        run_etl_for_date(td)
    else:
        # schedule daily at 02:00 UTC (change to local timezone if needed)
        schedule_time = os.getenv("ETL_SCHEDULE_TIME", "02:00")
        schedule.every().day.at(schedule_time).do(lambda: run_etl_for_date(datetime.utcnow().date() - timedelta(days=1)))
        logger.info(f"Scheduler iniciado. ETL se ejecutará diariamente a las {schedule_time} UTC (procesando ayer).")
        while True:
            schedule.run_pending()
            time.sleep(30)

if __name__ == "__main__":
    # CLI options: --run-once YYYY-MM-DD
    run_once = False
    tdate = None
    if len(sys.argv) > 1:
        if sys.argv[1] == "--run-once":
            run_once = True
            if len(sys.argv) > 2:
                tdate = datetime.strptime(sys.argv[2], "%Y-%m-%d").date()
    main(run_once=run_once, target_date=tdate)
