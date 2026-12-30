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
log = logging.getLogger("comprasConsumosPya")

TABLE = "comprasConsumosPya"
DATASET = "pya"
BQ_PROJECT = "ia-bigquery-397516"
CHUNK = 20000
MESES_RECARGA = 3   # mes actual + 2 anteriores (pueden anular o corregir documentos)

# Compras y consumos de inventario desde SAG (movimientos + movimientos_items).
# Una fila por línea de artículo. Excluye ventas (FE, FX, FD, FJ): no son compra ni consumo
# y son la mayoría de las líneas. OC queda aparte para no duplicar con las facturas.
QUERY = """
SELECT m.ka_nl_movimiento                          AS idMovimiento,
       CAST(m.d_fecha_documento AS date)           AS fechaDocumento,
       CONVERT(char(7), m.d_fecha_documento, 120)  AS mes,
       f.k_sc_codigo_fuente                        AS codFuente,
       f.sc_nombre_fuente                          AS fuente,
       f.sc_signo_inventario                       AS signoInventario,
       tm.tipoMovimiento,
       m.n_numero_documento                        AS numeroDocumento,
       m.ka_nl_tercero                             AS idTercero,
       m.sc_beneficiario                           AS beneficiario,
       b.ss_codigo                                 AS codBodega,
       b.ss_nombre                                 AS bodega,
       COALESCE(cci.k_sc_centro_costo, ccm.k_sc_centro_costo)           AS codCentroCosto,
       COALESCE(cci.sc_nombre_centro_costo, ccm.sc_nombre_centro_costo) AS centroCosto,
       a.k_sc_codigo_articulo                      AS codArticulo,
       a.sc_detalle_articulo                       AS articulo,
       a.ka_ni_grupo                               AS idGrupoArticulo,
       CAST(i.n_cantidad AS decimal(18, 4))                       AS cantidad,
       CAST(i.n_valor AS decimal(18, 4))                          AS valorUnitario,
       CAST(i.n_costo_promedio AS decimal(18, 4))                 AS costoPromedio,
       CAST(i.n_cantidad * i.n_valor AS decimal(18, 2))           AS valorTotal,
       CAST(i.n_cantidad * i.n_costo_promedio AS decimal(18, 2))  AS costoTotal
FROM dbo.movimientos_items i
JOIN dbo.movimientos m           ON m.ka_nl_movimiento     = i.ka_nl_movimiento
JOIN dbo.fuentes f               ON f.ka_ni_fuente         = m.ka_ni_fuente
JOIN dbo.bodegas b               ON b.ka_nl_bodega         = i.ka_nl_bodega
JOIN dbo.articulos a             ON a.ka_nl_articulo       = i.ka_nl_articulo
LEFT JOIN dbo.centros_costos cci ON cci.ka_ni_centro_costo = i.ka_ni_centro_costo
LEFT JOIN dbo.centros_costos ccm ON ccm.ka_ni_centro_costo = m.ka_ni_centro_costo
CROSS APPLY (SELECT CASE
                WHEN LTRIM(f.sc_nombre_fuente) LIKE 'DS %'
                  OR (f.sc_nombre_fuente LIKE '%DESCARGUE%' AND f.sc_nombre_fuente LIKE '%FERRETER%') THEN 'Consumo'
                WHEN f.k_sc_codigo_fuente IN ('CV','PV','CP','FP','DE','TC') THEN 'Compra'
                WHEN f.k_sc_codigo_fuente = 'OC'                             THEN 'Orden de compra'
                WHEN f.k_sc_codigo_fuente = 'TR'                             THEN 'Traslado'
                WHEN f.k_sc_codigo_fuente IN ('NF','RV','DV','DA')           THEN 'Devolución o ajuste'
                ELSE 'Otro'
             END AS tipoMovimiento) tm
WHERE m.d_fecha_documento >= ?
  AND m.sc_anulado = 'N'
  AND f.sc_afecta_inventario = 'S'
  AND f.k_sc_codigo_fuente NOT IN ('FE','FX','FD','FJ')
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
    log.info(f"Leyendo compras y consumos de SAG desde {desde}...")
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
    df["idGrupoArticulo"] = df["idGrupoArticulo"].astype("Int64")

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