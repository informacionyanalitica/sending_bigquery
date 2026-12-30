import os
import sys
import logging
import argparse
from datetime import date, datetime

import pandas as pd
import pyodbc
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from google.cloud import bigquery

load_dotenv()

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s",
                    datefmt="%H:%M:%S")
log = logging.getLogger("nominaHonorariosPya")

TABLE = "nominaHonorariosPya"
DATASET = "pya"
BQ_PROJECT = "ia-bigquery-397516"
CHUNK = 20000
MESES_RECARGA = 3   # mes actual + 2 anteriores (la contabilidad se ajusta hacia atrás)

# Costo de nómina y honorarios desde la contabilidad de SAG (movimientos_valores).
# Cuentas iguales al tablero "Nómina y Honorarios 2026" del doctor Carlos (ene-sep 2026 = $48.403 M).
# Agrupado por documento, centro de costo y cuenta. El tercero solo se guarda en
# honorarios (médico o proveedor); en nómina se omite para no dejar salarios por persona.
QUERY = """
SELECT m.ka_nl_movimiento                          AS idMovimiento,
       CAST(m.d_fecha_documento AS date)           AS fechaDocumento,
       CONVERT(char(7), m.d_fecha_documento, 120)  AS mes,
       f.k_sc_codigo_fuente                        AS codFuente,
       f.sc_nombre_fuente                          AS fuente,
       m.n_numero_documento                        AS numeroDocumento,
       cc.k_sc_centro_costo                        AS codCentroCosto,
       cc.sc_nombre_centro_costo                   AS centroCosto,
       c.k_sc_codigo_cuenta                        AS codCuenta,
       c.sc_nombre_cuenta                          AS cuenta,
       cat.categoria,
       ter.idTercero,
       COUNT(*)                                    AS lineas,
       CAST(SUM(v.n_valor) AS decimal(18, 2))      AS valor
FROM dbo.movimientos_valores v
JOIN dbo.movimientos m          ON m.ka_nl_movimiento    = v.ka_nl_movimiento
JOIN dbo.fuentes f              ON f.ka_ni_fuente        = m.ka_ni_fuente
JOIN dbo.cuentas_contables c    ON c.ka_ni_cuenta        = v.ka_ni_cuenta
LEFT JOIN dbo.centros_costos cc ON cc.ka_ni_centro_costo = v.ka_ni_centro_costo
CROSS APPLY (SELECT CASE
                -- Compensación asociados va primero: 510537 y 61100537 empiezan por 5105/611005
                WHEN c.k_sc_codigo_cuenta IN (
                    '510606','61100606','510642','61100642','510651','510537','61100537',
                    '510721','61100721','510737','510730','61100730','510736','61100736',
                    '51074502','51074503','51074504','51074505','51074506','51074507',
                    '6110074502','6110074503','6110074504','6110074505','6110074506','6110074507') THEN 'Compensación asociados'
                WHEN c.k_sc_codigo_cuenta LIKE '611005%' THEN 'Nómina asistencial'
                WHEN c.k_sc_codigo_cuenta LIKE '5105%'   THEN 'Nómina administrativa'
                WHEN c.k_sc_codigo_cuenta LIKE '611010%' THEN 'Honorarios médicos'
                WHEN c.k_sc_codigo_cuenta LIKE '5110%'   THEN 'Honorarios administrativos'
             END AS categoria) cat
CROSS APPLY (SELECT CASE WHEN cat.categoria LIKE 'Honorarios%' THEN v.ka_nl_tercero END AS idTercero) ter
WHERE m.d_fecha_documento >= ?
  AND m.sc_anulado = 'N'
  AND (   c.k_sc_codigo_cuenta LIKE '5105%'
       OR c.k_sc_codigo_cuenta LIKE '5110%'
       OR c.k_sc_codigo_cuenta LIKE '611005%'
       OR c.k_sc_codigo_cuenta LIKE '611010%'
       OR c.k_sc_codigo_cuenta IN (
           '510606','61100606','510642','61100642','510651','510537','61100537',
           '510721','61100721','510737','510730','61100730','510736','61100736',
           '51074502','51074503','51074504','51074505','51074506','51074507',
           '6110074502','6110074503','6110074504','6110074505','6110074506','6110074507'))
GROUP BY m.ka_nl_movimiento, CAST(m.d_fecha_documento AS date), CONVERT(char(7), m.d_fecha_documento, 120),
         f.k_sc_codigo_fuente, f.sc_nombre_fuente, m.n_numero_documento,
         cc.k_sc_centro_costo, cc.sc_nombre_centro_costo,
         c.k_sc_codigo_cuenta, c.sc_nombre_cuenta, cat.categoria, ter.idTercero
"""


def getSag():
    driver = os.getenv("SAG_DRIVER", "ODBC Driver 18 for SQL Server")
    return pyodbc.connect(
        f"DRIVER={{{driver}}};"
        f"SERVER={os.getenv('SAG_HOST')},{os.getenv('SAG_PORT')};"
        f"DATABASE={os.getenv('SAG_DB')};"
        f"UID={os.getenv('SAG_USER')};PWD={os.getenv('SAG_PASS', '')};"
        "Encrypt=yes;TrustServerCertificate=yes;",
        timeout=30,
    )


def getMariaEngine():
    user = os.getenv("DB_USER_TRANSACTION")
    pwd = os.getenv("DB_PASSWORD_TRANSACTION")
    host = os.getenv("DB_HOST_TRANSACTION")
    port = os.getenv("DB_PORT_TRANSACTION", "3306")
    return create_engine(f"mysql+pymysql://{user}:{pwd}@{host}:{port}/reportes")


def fechaDesde():
    """Primer día del mes de hace (MESES_RECARGA - 1) meses, o la fecha de --desde."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--desde", help="Fecha inicial YYYY-MM-DD (carga inicial)")
    args = parser.parse_args()
    if args.desde:
        return datetime.strptime(args.desde, "%Y-%m-%d").date()
    hoy = date.today()
    mes = hoy.month - (MESES_RECARGA - 1)
    anio = hoy.year
    while mes < 1:
        mes += 12
        anio -= 1
    return date(anio, mes, 1)


def refreshMaria(engine, df, desde):
    """Borra desde la fecha y recarga en una sola transacción: si algo falla, queda lo anterior."""
    dfm = df.astype(object).where(pd.notnull(df), None)
    cols = ",".join(f"`{c}`" for c in dfm.columns)
    vals = ",".join(["%s"] * len(dfm.columns))
    sql = f"INSERT INTO {TABLE} ({cols}) VALUES ({vals})"
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        cur.execute(f"DELETE FROM {TABLE} WHERE fechaDocumento >= %s", (desde,))
        for i in range(0, len(dfm), CHUNK):
            cur.executemany(sql, [tuple(r) for r in dfm.iloc[i:i + CHUNK].values])
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def refreshBigQuery(bq, df, desde):
    """Carga a una tabla temporal y reemplaza el periodo en una transacción."""
    tableId = f"{BQ_PROJECT}.{DATASET}.{TABLE}"
    stgId = f"{BQ_PROJECT}.{DATASET}.stg_{TABLE}"
    schema = bq.get_table(tableId).schema
    bq.load_table_from_dataframe(
        df, stgId,
        job_config=bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_TRUNCATE"),
    ).result()
    bq.query(
        f"""
        BEGIN TRANSACTION;
        DELETE FROM `{tableId}` WHERE fechaDocumento >= @desde;
        INSERT INTO `{tableId}` SELECT * FROM `{stgId}`;
        COMMIT TRANSACTION;
        """,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("desde", "DATE", desde)]),
    ).result()


try:
    desde = fechaDesde()
    log.info(f"Leyendo nómina y honorarios de SAG desde {desde}...")
    conn = getSag()
    df = pd.read_sql(QUERY, conn, params=[desde], coerce_float=False)  # conserva Decimal para NUMERIC
    conn.close()
    log.info(f"Filas leídas: {len(df)}")

    # Protección: sin datos en todo el periodo es sospechoso, no tocar nada
    if df.empty:
        raise RuntimeError(f"SAG no devolvió filas desde {desde}. No se modificó ninguna tabla.")

    df["fechaDocumento"] = pd.to_datetime(df["fechaDocumento"]).dt.date
    df["idMovimiento"] = df["idMovimiento"].astype("int64")
    df["numeroDocumento"] = df["numeroDocumento"].astype("Int64")
    df["idTercero"] = df["idTercero"].astype("Int64")
    df["lineas"] = df["lineas"].astype("int64")

    # ---------- MariaDB ----------
    engine = getMariaEngine()
    refreshMaria(engine, df, desde)
    log.info(f"MariaDB: periodo desde {desde} recargado con {len(df)} filas")

    # ---------- BigQuery ----------
    bq = bigquery.Client(project=BQ_PROJECT)
    refreshBigQuery(bq, df, desde)
    log.info(f"BigQuery: periodo desde {desde} recargado con {len(df)} filas")

    # Última línea: "filas , tabla , fecha" (la usa email_notification del DAG)
    print(f"{len(df)} , {TABLE} , {datetime.now():%Y-%m-%d}")

except Exception as e:
    log.error(f"Error: {e}")
    sys.exit(1)