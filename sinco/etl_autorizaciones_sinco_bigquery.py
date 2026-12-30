"""
ETL Autorizaciones SINCO -> BigQuery
------------------------------------
Lee los reportes mensuales "Detallado_Autorizaciones_Medellin_AAAAMM.csv" de SINCO (todas las
agrupaciones: consultas, medicamentos, procedimientos, etc.) desde el Drive montado en el servidor
y los carga en ia-bigquery-397516.sinco.autorizacionesSinco.

Ubicacion de los archivos (se buscan en el año actual y el anterior):
    {PATH_DRIVE_SINCO}/<año>/<n. Mes>/SINCO GLOBAL/Autorizaciones/Detallado_Autorizaciones_Medellin_AAAAMM.csv
Si el mismo AAAAMM esta en varias carpetas, se toma el archivo modificado mas reciente.

Que meses se cargan (validacion):
    Cada archivo se compara con lo que ya hay en BigQuery (columna fechaArchivo = fecha de
    modificacion del archivo cuando se cargo). Se carga un mes si:
      - todavia no esta en BigQuery, o
      - el archivo fue modificado despues de la ultima carga de ese mes (lo reemplazaron).
    Ejemplo: el primer miercoles de enero llegan diciembre (actualizado) y enero (nuevo) -> se
    cargan esos dos; los demas meses no cambiaron y no se tocan. Si no hay cambios, no carga nada.

Carga de cada mes: DELETE de ese mes + INSERT, en una transaccion (no duplica).

Uso:
    python etl_autorizaciones_sinco_bigquery.py               -> carga solo los meses nuevos o modificados
    python etl_autorizaciones_sinco_bigquery.py --todos       -> recarga todos los archivos encontrados
    python etl_autorizaciones_sinco_bigquery.py "ruta1.csv" ["ruta2.csv" ...] -> carga archivos puntuales

Variables .env:
    PATH_DRIVE                      Drive montado (Informacion y Analitica)
    PATH_DRIVE_SINCO                (opcional) por defecto {PATH_DRIVE}/BASES DE DATOS
    GOOGLE_APPLICATION_CREDENTIALS  JSON de la cuenta de servicio de BigQuery
"""
import gc
import glob
import logging
import os
import re
import sys
import time
import unicodedata
from datetime import date, datetime, timezone

import pandas as pd
from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

load_dotenv()

# ---------------------------------------------------------------------
# Configuracion
# ---------------------------------------------------------------------
PROYECTO = "ia-bigquery-397516"
DATASET = "sinco"
TABLA = "autorizacionesSinco"
UBICACION = "us-east1"
DESTINO = f"{PROYECTO}.{DATASET}.{TABLA}"

PATH_DRIVE = os.environ.get("PATH_DRIVE", "")
PATH_DRIVE_SINCO = os.environ.get("PATH_DRIVE_SINCO", f"{PATH_DRIVE}/BASES DE DATOS")
RUTA_MES = ["SINCO GLOBAL", "Autorizaciones"]
PATRON_ARCHIVO = r"^Detallado_Autorizaciones_Medellin_(\d{6})\.csv$"


# ---------------------------------------------------------------------
# Logs: solo por consola (Airflow los guarda en el log de la tarea)
# ---------------------------------------------------------------------
def configurar_log():
    logger = logging.getLogger("etl_autorizaciones_sinco")
    logger.setLevel(logging.INFO)
    if logger.handlers:
        return logger
    consola = logging.StreamHandler(sys.stdout)
    consola.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S"))
    logger.addHandler(consola)
    return logger


log = configurar_log()

# columnas del reporte -> camelCase ("Mes" se convierte en mesReporte aparte)
COLUMNAS = {
    "Numero Orden Serie": "numeroOrdenSerie",
    "Estado Autorización - DESC": "estadoAutorizacionDesc",
    "Estado Autorización - Codigo_Op": "estadoAutorizacionCodigo",
    "Afiliado - Codigo_Tipo_Identificacion": "afiliadoTipoIdentificacion",
    "Afiliado - Numero_Identificacion": "afiliadoNumeroIdentificacion",
    "Afiliado - Nombre Completo": "afiliadoNombreCompleto",
    "Afiliado - Primer Apellido": "afiliadoPrimerApellido",
    "Afiliado - Segundo Apellido": "afiliadoSegundoApellido",
    "Afiliado - Primer_Nombre": "afiliadoPrimerNombre",
    "Afiliado - Segundo_Nombre": "afiliadoSegundoNombre",
    "Ind Plan Complementario": "indPlanComplementario",
    "Regional Agrupadora - DESC": "regionalAgrupadoraDesc",
    "Regional Agrupadora - Codigo_Op": "regionalAgrupadoraCodigo",
    "Regional - DESC": "regionalDesc",
    "Regional - Codigo_Op": "regionalCodigo",
    "IPS Básica - DESC": "ipsBasicaDesc",
    "IPS Básica - Codigo Op": "ipsBasicaCodigo",
    "IPS Emite - DESC": "ipsEmiteDesc",
    "IPS Emite - Codigo_Op": "ipsEmiteCodigo",
    "Categoria Diagnostico [Egreso] - DESC": "categoriaDiagnosticoDesc",
    "Categoria Diagnostico [Egreso] - Codigo_Op": "categoriaDiagnosticoCodigo",
    "Diagnostico - Codigo_Op": "diagnosticoCodigo",
    "Diagnostico - DESC": "diagnosticoDesc",
    "Fecha Atencion Prestacion": "fechaAtencionPrestacion",
    "Fecha Emision Autorizacion": "fechaEmisionAutorizacion",
    "Fecha Digitacion Autorizacion": "fechaDigitacionAutorizacion",
    "Fecha Impresion": "fechaImpresion",
    "Fecha Vencimiento": "fechaVencimiento",
    "IPS Atiende - DESC": "ipsAtiendeDesc",
    "IPS Atiende - Codigo_Op": "ipsAtiendeCodigo",
    "Prestador Atiende - Codigo Op": "prestadorAtiendeCodigo",
    "Prestador Atiende - DESC": "prestadorAtiendeDesc",
    "Agrupación Salud - DESC": "agrupacionSaludDesc",
    "Agrupación Salud - Codigo_Op": "agrupacionSaludCodigo",
    "Sexo Afiliado EPS": "sexoAfiliado",
    "Ciduad Residencia(BHE) - DESC": "ciudadResidenciaDesc",
    "Ciduad Residencia(BHE) - Codigo_Ciudad_Op": "ciudadResidenciaCodigo",
    "Nivel Ingreso EPS": "nivelIngreso",
    "Orden Agrupación - DESC": "ordenAgrupacionDesc",
    "Orden Agrupación - Codigo_Op": "ordenAgrupacionCodigo",
    "Prestación - DESC": "prestacionDesc",
    "Prestación - Codigo_Op": "prestacionCodigo",
    "Fecha Nacimiento": "fechaNacimiento",
    "Tipo Prestación": "tipoPrestacion",
    "Tipo Convenio - Codigo_Op": "tipoConvenioCodigo",
    "Tipo Convenio - DESC": "tipoConvenioDesc",
    "Tipo Cobro - DESC": "tipoCobroDesc",
    "Tipo Cobro - Codigo_Op": "tipoCobroCodigo",
    "Ind Alto Costo": "indAltoCosto",
    "Ind Modulo Urgencias": "indModuloUrgencias",
    "Prestador Remite Aut - Numero Identificacion": "prestadorRemiteAutIdentificacion",
    "Prestador Remite Aut - DESC": "prestadorRemiteAutDesc",
    "Prestador Remite Pres - Numero Identificacion": "prestadorRemitePresIdentificacion",
    "Prestador Remite Pres - DESC": "prestadorRemitePresDesc",
    "Producto Pac Eps - ID": "productoPacEpsId",
    "Producto Pac Eps - DESC": "productoPacEpsDesc",
    "Producto Pac Eps - Codigo_Op": "productoPacEpsCodigo",
    "Rol Afiliado EPS - Descripcion": "rolAfiliadoDesc",
    "Rol Afiliado EPS - Codigo_Rol_Afiliado_Op": "rolAfiliadoCodigo",
    "Usuario Txt": "usuarioTxt",
    "Cod Tratamiento RAF Op": "codTratamientoRaf",
    "Fecha Fin Tratamiento": "fechaFinTratamiento",
    "Fecha Inicio Tratamiento": "fechaInicioTratamiento",
    "Fecha Proxima Entrega": "fechaProximaEntrega",
    "Num Entregas Actuales": "numEntregasActuales",
    "Num Entregas Totales": "numEntregasTotales",
    "Cant. Prestaciones": "cantPrestaciones",
}
COLUMNAS_FECHA = [
    "fechaAtencionPrestacion", "fechaEmisionAutorizacion", "fechaDigitacionAutorizacion",
    "fechaImpresion", "fechaVencimiento", "fechaNacimiento", "fechaFinTratamiento",
    "fechaInicioTratamiento", "fechaProximaEntrega",
]
COLUMNAS_ENTERAS = ["numEntregasActuales", "numEntregasTotales", "cantPrestaciones"]
COLUMNAS_CONTROL = ["mesReporte", "archivoOrigen", "fechaArchivo", "fechaCargue"]

MESES = {
    "ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
    "jul": 7, "ago": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dic": 12,
}


# ---------------------------------------------------------------------
# Utilidades de limpieza
# ---------------------------------------------------------------------
def normalizar_encabezado(nombre):
    s = unicodedata.normalize("NFKD", str(nombre)).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"\s+", " ", s).strip().lower()


def parsear_mes(valor):
    """'ene-26' -> 2026-01-01"""
    m = re.fullmatch(r"\s*([A-Za-z]{3,4})[\s\-/\.]*(\d{2}|\d{4})\s*", str(valor))
    if not m or m.group(1).lower() not in MESES:
        return None
    anio = int(m.group(2))
    return date(anio + 2000 if anio < 100 else anio, MESES[m.group(1).lower()], 1)


def a_fecha(serie):
    """SINCO exporta las fechas como mes/dia/año (1/30/2026, 01/07/2026). Vacios -> None."""
    s = serie.astype("string").str.strip()
    fecha = pd.to_datetime(s, format="%m/%d/%Y", errors="coerce")
    return fecha.dt.date.astype(object).where(fecha.notna(), None)


def texto(serie):
    """Quita espacios y el apostrofo que Excel deja en codigos ('-2)."""
    s = serie.astype("string").str.strip().str.lstrip("'")
    return s.where(s.notna() & (s != ""), None)


def periodo_a_fecha(periodo):
    """'202601' -> 2026-01-01"""
    return date(int(periodo[:4]), int(periodo[4:]), 1)


# ---------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------
def buscar_archivos():
    """{AAAAMM: ruta} con el archivo mas reciente de cada mes, en el año actual y el anterior."""
    anio = datetime.now().year
    encontrados = {}
    for a in (anio, anio - 1):
        for ruta in glob.glob(os.path.join(PATH_DRIVE_SINCO, str(a), "*", *RUTA_MES, "*.csv")):
            m = re.match(PATRON_ARCHIVO, os.path.basename(ruta))
            if not m:
                continue
            periodo = m.group(1)
            if periodo not in encontrados or os.path.getmtime(ruta) > os.path.getmtime(encontrados[periodo]):
                encontrados[periodo] = ruta
    return dict(sorted(encontrados.items()))


def fecha_archivo(ruta):
    return datetime.fromtimestamp(int(os.path.getmtime(ruta)), tz=timezone.utc)


def meses_cargados(cliente):
    """{fecha mes: fechaArchivo con la que se cargo} de lo que ya esta en BigQuery."""
    try:
        cliente.get_table(DESTINO)
    except NotFound:
        return {}
    filas = cliente.query(f"SELECT mesReporte, MAX(fechaArchivo) AS fechaArchivo FROM `{DESTINO}` GROUP BY mesReporte").result()
    return {f.mesReporte: f.fechaArchivo for f in filas}


def seleccionar_pendientes(archivos, cargados):
    pendientes = {}
    for periodo, ruta in archivos.items():
        mes = periodo_a_fecha(periodo)
        actual = fecha_archivo(ruta)
        anterior = cargados.get(mes)
        if anterior is None:
            log.info(f"Mes {periodo} | nuevo -> se carga")
            pendientes[periodo] = ruta
        elif actual > anterior:
            log.info(f"Mes {periodo} | archivo modificado ({anterior:%Y-%m-%d %H:%M} -> {actual:%Y-%m-%d %H:%M} UTC) -> se recarga")
            pendientes[periodo] = ruta
        else:
            log.info(f"Mes {periodo} | sin cambios, se omite")
    return pendientes


def leer_archivo(ruta):
    # CSV de SINCO: UTF-8 con BOM, separado por ";". Texto tipo Arrow para usar menos memoria
    # (cada archivo mensual pesa ~400 MB).
    return pd.read_csv(ruta, sep=";", encoding="utf-8-sig", dtype="string[pyarrow]", low_memory=False)


# ---------------------------------------------------------------------
# Transform
# ---------------------------------------------------------------------
def limpiar(df, ruta, periodo):
    df.columns = [str(c).strip() for c in df.columns]
    mapa_norm = {normalizar_encabezado(c): c for c in df.columns}

    # 1. mes del reporte: debe coincidir con el AAAAMM del nombre del archivo
    col_mes = mapa_norm.get("mes")
    if col_mes is None:
        raise ValueError("El archivo no trae la columna 'Mes'")
    meses = {parsear_mes(v) for v in df[col_mes].dropna().unique()}
    esperado = periodo_a_fecha(periodo)
    if meses != {esperado}:
        raise ValueError(f"La columna Mes trae {sorted(str(m) for m in meses)} pero el archivo es de {periodo}")
    df = df.drop(columns=[col_mes])

    # 2. renombrar a camelCase (sin tildes ni mayusculas, por si SINCO cambia algo)
    mapa = {normalizar_encabezado(k): v for k, v in COLUMNAS.items()}
    renombres, nuevas = {}, []
    for c in df.columns:
        if normalizar_encabezado(c) in mapa:
            renombres[c] = mapa[normalizar_encabezado(c)]
        else:
            nuevas.append(c)
    if nuevas:
        raise ValueError(f"Columnas nuevas en el archivo (agregarlas a COLUMNAS): {nuevas}")
    df = df.rename(columns=renombres)
    for c in set(COLUMNAS.values()) - set(renombres.values()):
        log.warning(f"El archivo no trae la columna {c}: se carga vacia")
        df[c] = None

    # 3. tipos
    for c in COLUMNAS.values():
        if c in COLUMNAS_FECHA:
            df[c] = a_fecha(df[c])
        elif c in COLUMNAS_ENTERAS:
            df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
        else:
            df[c] = texto(df[c])

    df["mesReporte"] = esperado
    df["archivoOrigen"] = os.path.basename(ruta)
    df["fechaArchivo"] = pd.Timestamp(fecha_archivo(ruta))
    df["fechaCargue"] = pd.Timestamp.now(tz="UTC")
    return df[list(COLUMNAS.values()) + COLUMNAS_CONTROL]


def esquema():
    campos = [bigquery.SchemaField(c, "DATE" if c in COLUMNAS_FECHA else "INT64" if c in COLUMNAS_ENTERAS else "STRING")
              for c in COLUMNAS.values()]
    return campos + [
        bigquery.SchemaField("mesReporte", "DATE"),
        bigquery.SchemaField("archivoOrigen", "STRING"),
        bigquery.SchemaField("fechaArchivo", "TIMESTAMP"),
        bigquery.SchemaField("fechaCargue", "TIMESTAMP"),
    ]


# ---------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------
def preparar_tabla(cliente):
    dataset = bigquery.Dataset(f"{PROYECTO}.{DATASET}")
    dataset.location = UBICACION
    cliente.create_dataset(dataset, exists_ok=True)
    tabla = bigquery.Table(DESTINO, schema=esquema())
    tabla.time_partitioning = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.MONTH, field="mesReporte")
    tabla.clustering_fields = ["agrupacionSaludCodigo", "ipsBasicaCodigo", "prestacionCodigo"]
    cliente.create_table(tabla, exists_ok=True)


def cargar_mes(cliente, df):
    staging = f"{PROYECTO}.{DATASET}._stg_{TABLA}"
    cliente.load_table_from_dataframe(
        df, staging, job_config=bigquery.LoadJobConfig(schema=esquema(), write_disposition="WRITE_TRUNCATE"),
    ).result()
    columnas = ", ".join(f"`{f.name}`" for f in esquema())
    cliente.query(f"""
        BEGIN TRANSACTION;
        DELETE FROM `{DESTINO}` WHERE mesReporte IN (SELECT DISTINCT mesReporte FROM `{staging}`);
        INSERT INTO `{DESTINO}` ({columnas}) SELECT {columnas} FROM `{staging}`;
        COMMIT TRANSACTION;
    """).result()
    cliente.delete_table(staging, not_found_ok=True)


# ---------------------------------------------------------------------
# Proceso
# ---------------------------------------------------------------------
def procesar_archivo(cliente, periodo, ruta):
    inicio = time.time()
    try:
        df = leer_archivo(ruta)
        leidas = len(df)
        df = limpiar(df, ruta, periodo)
        cargar_mes(cliente, df)
        log.info(f"Mes {periodo} | OK | {leidas} filas | {time.time() - inicio:.1f}s | {ruta}")
        return leidas
    except Exception as e:
        log.exception(f"Mes {periodo} | ERROR -> {e!r} | {ruta}")
        return None
    finally:
        df = None
        gc.collect()


def main(argumentos):
    inicio = time.time()
    log.info("=" * 90)
    cliente = bigquery.Client(project=PROYECTO, location=UBICACION)   # usa GOOGLE_APPLICATION_CREDENTIALS
    preparar_tabla(cliente)

    rutas = [a for a in argumentos if a != "--todos"]
    if rutas:                                                           # archivos puntuales
        pendientes = {}
        for r in rutas:
            m = re.match(PATRON_ARCHIVO, os.path.basename(r))
            if not m:
                raise ValueError(f"Nombre de archivo no valido (se espera Detallado_Autorizaciones_Medellin_AAAAMM.csv): {r}")
            pendientes[m.group(1)] = r
        log.info(f"ETL autorizaciones SINCO | archivos puntuales: {len(pendientes)}")
    else:
        archivos = buscar_archivos()
        log.info(f"ETL autorizaciones SINCO | {len(archivos)} archivos en {PATH_DRIVE_SINCO}: {', '.join(archivos) or 'ninguno'}")
        if not archivos:
            raise FileNotFoundError(f"No hay archivos Detallado_Autorizaciones_Medellin_AAAAMM.csv en {PATH_DRIVE_SINCO}/<año>/*/{'/'.join(RUTA_MES)}")
        pendientes = archivos if "--todos" in argumentos else seleccionar_pendientes(archivos, meses_cargados(cliente))

    filas, errores = 0, []
    for periodo, ruta in pendientes.items():
        resultado = procesar_archivo(cliente, periodo, ruta)
        if resultado is None:
            errores.append(periodo)
        else:
            filas += resultado

    if not pendientes:
        log.info("No hay meses nuevos ni modificados: no se carga nada")
    log.info(f"Fin | meses cargados {len(pendientes) - len(errores)} | con error {len(errores)} {errores or ''} | "
             f"filas {filas} | duracion {time.time() - inicio:.1f}s")
    return filas, errores


if __name__ == "__main__":
    try:
        filas, errores = main(sys.argv[1:])
    except Exception as e:
        log.exception(f"ERROR -> {e!r}")
        sys.exit(1)
    # Ultima linea de la salida (formato estandar de los ETL: filas , tabla , fecha) -> la toma el DAG para el correo
    print(f"{filas} , {DESTINO} , {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", flush=True)
    # Si algun mes fallo, la tarea queda en error en Airflow (y llega el correo de falla).
    # Ese mes se vuelve a intentar solo en la siguiente ejecucion porque no quedo cargado.
    if errores:
        sys.exit(1)