"""
ETL perfiles de laboratorio -> BigQuery
Origen : MariaDB vista reportes.perfilesExamenesView (perfiles + datos del paciente de results)
Destino: ia-bigquery-397516.ayudas_diagnosticas.perfilesLaboratorio (particionada por mes de fechaValidacion, clustering fechaValidacion/sede/examen)

Uso:
  python etl_perfilesLaboratorio.py                     -> carga solo el día anterior (uso diario del DAG)
  python etl_perfilesLaboratorio.py --fecha 2026-11-20  -> recarga un día puntual
  python etl_perfilesLaboratorio.py --historico         -> carga 2025-01-01 hasta ayer, por lotes mensuales (una sola vez)

Cada rango que se carga se borra antes en BigQuery, así que se puede volver a correr sin duplicar.
"""
import os
import sys
from datetime import date, datetime, timedelta

import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery

# Carga el archivo .env y las herramientas compartidas (igual que los demás ETL)
load_dotenv()
PATH_TOOLS = os.environ.get("PATH_TOOLS")
sys.path.insert(1, os.path.abspath(PATH_TOOLS))
import func_process  # noqa: E402

# ---------------- Configuración ----------------
PROYECTO = "ia-bigquery-397516"
DATASET = "ayudas_diagnosticas"
TABLA = "perfilesLaboratorio"
TABLA_ID = f"{PROYECTO}.{DATASET}.{TABLA}"
FECHA_INICIO_HISTORICO = date(2025, 1, 1)
ESQUEMA_MARIADB = "reportes"

# Lee de la vista reportes.perfilesExamenesView (SQL SECURITY DEFINER: el usuario analitica puede consultarla).
# En la vista fechaValidacion es solo fecha y la hora viene aparte en horaValidacion.
QUERY = """
SELECT
    v._order            AS orden,
    v.panel,
    v.name              AS examen,
    v.result            AS resultado,
    v.refmin            AS refMin,
    v.refmax            AS refMax,
    v.comment           AS comentario,
    v.tecnic            AS tecnica,
    v.fechaValidacion,
    v.horaValidacion,
    v.responsable,
    v.area,
    v.pathology         AS patologico,
    v.unit              AS unidad,
    v.patientId         AS documentoPaciente,
    v.namePatient       AS nombrePaciente,
    v.lastName          AS apellidoPaciente,
    v.sede,
    v.empresa,
    v.medico,
    v.entryDate         AS fechaIngreso,
    v.autorizacionSura
FROM reportes.perfilesExamenesView v
WHERE v.fechaValidacion >= '{desde}'
  AND v.fechaValidacion <  '{hasta}'
"""

SCHEMA = [
    bigquery.SchemaField("orden", "STRING"),
    bigquery.SchemaField("panel", "STRING"),
    bigquery.SchemaField("examen", "STRING"),
    bigquery.SchemaField("resultado", "STRING"),
    bigquery.SchemaField("refMin", "STRING"),
    bigquery.SchemaField("refMax", "STRING"),
    bigquery.SchemaField("comentario", "STRING"),
    bigquery.SchemaField("tecnica", "STRING"),
    bigquery.SchemaField("fechaValidacion", "DATETIME"),
    bigquery.SchemaField("responsable", "STRING"),
    bigquery.SchemaField("area", "STRING"),
    bigquery.SchemaField("patologico", "STRING"),
    bigquery.SchemaField("unidad", "STRING"),
    bigquery.SchemaField("documentoPaciente", "STRING"),
    bigquery.SchemaField("nombrePaciente", "STRING"),
    bigquery.SchemaField("apellidoPaciente", "STRING"),
    bigquery.SchemaField("sede", "STRING"),
    bigquery.SchemaField("empresa", "STRING"),
    bigquery.SchemaField("medico", "STRING"),
    bigquery.SchemaField("fechaIngreso", "DATETIME"),
    bigquery.SchemaField("autorizacionSura", "STRING"),
    bigquery.SchemaField("fechaCarga", "DATETIME"),
]


# ---------------- Funciones ----------------
def crearTablaSiNoExiste(cliente):
    tabla = bigquery.Table(TABLA_ID, schema=SCHEMA)
    tabla.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.MONTH, field="fechaValidacion"
    )
    tabla.clustering_fields = ["fechaValidacion", "sede", "examen"]
    cliente.create_table(tabla, exists_ok=True)


def rangosMensuales(desde, hasta):
    """Parte [desde, hasta) en lotes de máximo un mes."""
    inicio = desde
    while inicio < hasta:
        siguienteMes = (inicio.replace(day=1) + timedelta(days=32)).replace(day=1)
        fin = min(siguienteMes, hasta)
        yield inicio, fin
        inicio = fin


def extraer(desde, hasta):
    # desde/hasta son objetos date generados por el script, no entrada externa
    sql = QUERY.format(desde=desde.isoformat(), hasta=hasta.isoformat())
    df = func_process.load_df_server(sql, ESQUEMA_MARIADB)
    if df is None:
        raise RuntimeError(f"Falló la extracción de MariaDB para {desde} a {hasta} (revisar el error arriba)")
    return df


def transformar(df):
    # Une fecha + hora de validación en un solo DATETIME
    df["fechaValidacion"] = (
        pd.to_datetime(df["fechaValidacion"], errors="coerce")
        + pd.to_timedelta(df["horaValidacion"].astype(str), errors="coerce").fillna(pd.Timedelta(0))
    )
    df = df.drop(columns=["horaValidacion"])
    df["fechaIngreso"] = pd.to_datetime(df["fechaIngreso"], errors="coerce")
    # Órdenes repetidas en results duplican filas idénticas en la vista
    df = df.drop_duplicates().reset_index(drop=True)
    columnasTexto = [c.name for c in SCHEMA if c.field_type == "STRING"]
    for col in columnasTexto:
        df[col] = df[col].astype("string").str.strip()
    df["fechaCarga"] = pd.Timestamp(datetime.now()).floor("s")
    return df


def cargar(cliente, df, desde, hasta):
    # Borra el rango antes de insertar para que una re-ejecución no duplique
    cliente.query(
        f"DELETE FROM `{TABLA_ID}` WHERE fechaValidacion >= @desde AND fechaValidacion < @hasta",
        job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("desde", "DATETIME", datetime.combine(desde, datetime.min.time())),
            bigquery.ScalarQueryParameter("hasta", "DATETIME", datetime.combine(hasta, datetime.min.time())),
        ]),
    ).result()

    if df.empty:
        return 0

    trabajo = cliente.load_table_from_dataframe(
        df, TABLA_ID,
        job_config=bigquery.LoadJobConfig(schema=SCHEMA, write_disposition="WRITE_APPEND"),
    )
    trabajo.result()
    return len(df)


def main():
    hoy = date.today()
    cliente = bigquery.Client(project=PROYECTO)
    crearTablaSiNoExiste(cliente)

    if "--historico" in sys.argv:
        desde, hasta = FECHA_INICIO_HISTORICO, hoy  # hasta es exclusivo: nunca se carga el día en curso
    elif "--fecha" in sys.argv:
        desde = date.fromisoformat(sys.argv[sys.argv.index("--fecha") + 1])
        hasta = desde + timedelta(days=1)
    else:
        desde = hoy - timedelta(days=1)  # solo el día anterior
        hasta = hoy

    totalFilas = 0
    for inicioLote, finLote in rangosMensuales(desde, hasta):
        df = transformar(extraer(inicioLote, finLote))
        filas = cargar(cliente, df, inicioLote, finLote)
        totalFilas += filas
        print(f"Lote {inicioLote} a {finLote - timedelta(days=1)}: {filas} filas")

    # --- Salida final que lee el DAG: ajustar al formato de tus otros ETL ---
    print("Proceso finalizado correctamente")
    print(f"{totalFilas} , {TABLA_ID} , {hoy}")  # send_email.py necesita proyecto.dataset.tabla


if __name__ == "__main__":
    main()