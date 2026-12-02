import pandas as pd
import sys, os
from datetime import datetime
from dotenv import load_dotenv
from dateutil.relativedelta import relativedelta

# Carga el archivo .env
load_dotenv()
PATH_TOOLS = os.environ.get("PATH_TOOLS")
path = os.path.abspath(PATH_TOOLS)
sys.path.insert(1, path)

import func_process
import load_bigquery as loadbq
from convert_columns_dataframe import convertColumnDataFrame

# Configuración BigQuery
project_id_product = 'ia-bigquery-397516'
dataset_id = 'empleados'
table_name = 'costoColaboradores'
TABLA_BIGQUERY = f'{project_id_product}.{dataset_id}.{table_name}'

def to_camel_case(s):
    parts = s.split('_')
    return parts[0] + ''.join(word.capitalize() for word in parts[1:])

def columns_to_camel_case(df):
    df.columns = [to_camel_case(col) for col in df.columns]
    return df

def get_loaded_ids():
    print(f"[{datetime.now()}] Consultando ids ya cargados en BigQuery...")
    query = f"SELECT idCosto FROM `{TABLA_BIGQUERY}`"
    df = loadbq.read_data_bigquery(query, TABLA_BIGQUERY)
    if df is not None and not df.empty:
        print(f"[{datetime.now()}] Se encontraron {len(df)} ids ya cargados.")
        return set(df['idCosto'].astype(str))
    print(f"[{datetime.now()}] No hay ids previos en BigQuery.")
    return set()

def validate_and_load(df, tabla_bigquery):
    if df is not None and not df.empty:
        print(f"[{datetime.now()}] Enviando {len(df)} registros nuevos a BigQuery...")
        loadbq.load_data_bigquery(df, tabla_bigquery)
        print(f"[{datetime.now()}] ✓ Cargados {len(df)} registros nuevos en BigQuery.")
    else:
        print(f"[{datetime.now()}] ⚠ Sin registros nuevos para cargar.")

print("="*60)
print(f"[{datetime.now()}] INICIO DEL PROCESO ETL MENSUAL DE COSTO COLABORADORES")
print(f"Destino BigQuery: {TABLA_BIGQUERY}")
print("="*60)

# Calcular la fecha del 15 del mes anterior
now = datetime.now()
mes_anterior = now - relativedelta(months=1)
fecha_mes = datetime(mes_anterior.year, mes_anterior.month, 15).strftime('%Y-%m-%d')
print(f"[{datetime.now()}] Fecha objetivo para extracción: {fecha_mes}")

# Solo traer registros de ese mes anterior
SQL = f"SELECT * FROM analitica.costosCaloboradores WHERE fecha = '{fecha_mes}'"
print(f"[{datetime.now()}] Ejecutando consulta SQL para el mes anterior...")
df_costos = func_process.load_df_server(SQL, 'analitica')

if df_costos is not None and not df_costos.empty:
    print(f"[{datetime.now()}] DataFrame cargado con éxito. Registros obtenidos: {len(df_costos)}")
    print(f"[{datetime.now()}] Convirtiendo columnas a camelCase...")
    df_costos = columns_to_camel_case(df_costos)
    loaded_ids = get_loaded_ids()
    print(f"[{datetime.now()}] Filtrando registros ya existentes en BigQuery...")
    df_nuevos = df_costos[~df_costos['idCosto'].astype(str).isin(loaded_ids)]
    print(f"[{datetime.now()}] Registros nuevos a cargar: {len(df_nuevos)}")
    validate_and_load(df_nuevos, TABLA_BIGQUERY)
else:
    print(f"[{datetime.now()}] ⚠ Sin registros para cargar para la fecha {fecha_mes}.")
    df_nuevos = None

total_registros = len(df_nuevos) if df_nuevos is not None else 0
fecha_cargue = datetime.now().strftime('%Y-%m-%d')
print("="*60)
print(f"[{datetime.now()}] PROCESO FINALIZADO")
print(f"Resumen: {total_registros} registros procesados.")
print(f"Tabla destino: {TABLA_BIGQUERY}")
print(f"Fecha de carga: {fecha_cargue}")
print("="*60)
print(f"{total_registros},{TABLA_BIGQUERY},{fecha_cargue}")