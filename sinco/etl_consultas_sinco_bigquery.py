"""
ETL consultas medicas SINCO -> BigQuery
--------------------------------
Lee el reporte "Inf. Detallado de Autorizaciones" de SINCO (Consolidado Autorizaciones Ene-XXX AAAA.xlsx, acumulado del año)
desde el Drive montado en el servidor y lo carga en ia-bigquery-397516.sinco.consultasSinco.

Ubicacion del archivo (cambia de carpeta cada mes, se toma el mas reciente):
    {PATH_DRIVE_SINCO}/<año>/<n. Mes>/Consultas medicas SINCO/Consolidado Autorizaciones*.xlsx

El reporte trae columnas pivote de mes cuyo nombre cambia cada mes (ej. "Nov 2026", "oct-26").
Se convierten en mesReporte (DATE, dia 1 del mes) y cantidad (INT64).

Carga (la informacion se agrega, no se borra):
    por cada mesReporte que trae el archivo -> DELETE de ese mes + INSERT, en una transaccion.
    Los meses anteriores se conservan y si el DAG corre dos veces (dia 5 y 6) no se duplica nada.

Uso:
    python etl_consultas_sinco_bigquery.py                       -> busca el archivo mas reciente en el Drive montado
    python etl_consultas_sinco_bigquery.py "/ruta/archivo"       -> carga un archivo puntual (pruebas o carga manual)

Variables .env:
    PATH_DRIVE                      Drive montado (Informacion y Analitica)
    PATH_DRIVE_SINCO                (opcional) por defecto {PATH_DRIVE}/BASES DE DATOS
    GOOGLE_APPLICATION_CREDENTIALS  JSON de la cuenta de servicio de BigQuery
"""
import glob
import logging
import os
import re
import sys
import time
import unicodedata
from datetime import date, datetime

import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()

# ---------------------------------------------------------------------
# Configuracion
# ---------------------------------------------------------------------
PROYECTO = "ia-bigquery-397516"
DATASET = "sinco"
TABLA = "consultasSinco"
UBICACION = "us-east1"

PATH_DRIVE = os.environ.get("PATH_DRIVE", "")
PATH_DRIVE_SINCO = os.environ.get("PATH_DRIVE_SINCO", f"{PATH_DRIVE}/BASES DE DATOS")
RUTA_MES = ["Consultas medicas SINCO"]          # ruta dentro de la carpeta del mes
PATRON_ARCHIVO = r"^Consolidado Autorizaciones.*\.xlsx$"


# ---------------------------------------------------------------------
# Logs: solo por consola (Airflow los guarda en el log de la tarea)
# ---------------------------------------------------------------------
def configurar_log():
    logger = logging.getLogger("etl_consultas_sinco")
    logger.setLevel(logging.INFO)
    if logger.handlers:
        return logger
    consola = logging.StreamHandler(sys.stdout)
    consola.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S"))
    logger.addHandler(consola)
    return logger


log = configurar_log()

# columnas del reporte -> camelCase
COLUMNAS = {
    "Numero Orden Serie ID": "numeroOrdenSerie",
    "Estado Autorización DESC": "estadoAutorizacionDesc",
    "Estado Autorización Codigo_Op": "estadoAutorizacionCodigo",
    "Afiliado Codigo_Tipo_Identificacion": "afiliadoTipoIdentificacion",
    "Afiliado Numero_Identificacion": "afiliadoNumeroIdentificacion",
    "Afiliado Nombre Completo": "afiliadoNombreCompleto",
    "Afiliado Primer Apellido": "afiliadoPrimerApellido",
    "Afiliado Segundo Apellido": "afiliadoSegundoApellido",
    "Afiliado Primer_Nombre": "afiliadoPrimerNombre",
    "Afiliado Segundo_Nombre": "afiliadoSegundoNombre",
    "Ind Plan Complementario Id": "indPlanComplementario",
    "Regional Agrupadora DESC": "regionalAgrupadoraDesc",
    "Regional Agrupadora Codigo_Op": "regionalAgrupadoraCodigo",
    "Regional DESC": "regionalDesc",
    "Regional Codigo_Op": "regionalCodigo",
    "IPS Básica DESC": "ipsBasicaDesc",
    "IPS Básica Codigo Op": "ipsBasicaCodigo",
    "IPS Emite DESC": "ipsEmiteDesc",
    "IPS Emite Codigo_Op": "ipsEmiteCodigo",
    "Categoria Diagnostico [Egreso] DESC": "categoriaDiagnosticoDesc",
    "Categoria Diagnostico [Egreso] Codigo_Op": "categoriaDiagnosticoCodigo",
    "Diagnostico Codigo_Op": "diagnosticoCodigo",
    "Diagnostico DESC": "diagnosticoDesc",
    "Fecha Atencion Prestacion ID": "fechaAtencionPrestacion",
    "Fecha Emision Autorizacion ID": "fechaEmisionAutorizacion",
    "Fecha Digitacion Autorizacion ID": "fechaDigitacionAutorizacion",
    "Fecha Impresion ID": "fechaImpresion",
    "Fecha Vencimiento ID": "fechaVencimiento",
    "IPS Atiende DESC": "ipsAtiendeDesc",
    "IPS Atiende Codigo_Op": "ipsAtiendeCodigo",
    "Prestador Atiende Codigo Op": "prestadorAtiendeCodigo",
    "Prestador Atiende DESC": "prestadorAtiendeDesc",
    "Agrupación Salud DESC": "agrupacionSaludDesc",
    "Agrupación Salud Codigo_Op": "agrupacionSaludCodigo",
    "Sexo Afiliado EPS DESC": "sexoAfiliadoDesc",
    "Ciduad Residencia(BHE) DESC": "ciudadResidenciaDesc",
    "Ciduad Residencia(BHE) Codigo_Ciudad_Op": "ciudadResidenciaCodigo",
    "Nivel Ingreso EPS Codigo_Nivel_Ingreso_Op": "nivelIngresoCodigo",
    "Orden Agrupación DESC": "ordenAgrupacionDesc",
    "Orden Agrupación Codigo_Op": "ordenAgrupacionCodigo",
    "Prestación DESC": "prestacionDesc",
    "Prestación Codigo_Op": "prestacionCodigo",
    "Fecha Nacimiento ID": "fechaNacimiento",
    "Tipo Prestación DESC": "tipoPrestacionDesc",
    "Tipo Convenio Codigo_Op": "tipoConvenioCodigo",
    "Tipo Convenio DESC": "tipoConvenioDesc",
    "Tipo Cobro DESC": "tipoCobroDesc",
    "Tipo Cobro Codigo_Op": "tipoCobroCodigo",
    "Ind Alto Costo ID": "indAltoCosto",
    "Ind Modulo Urgencias ID": "indModuloUrgencias",
    "Prestador Remite Aut Numero Identificacion": "prestadorRemiteAutIdentificacion",
    "Prestador Remite Aut DESC": "prestadorRemiteAutDesc",
    "Prestador Remite Pres Numero Identificacion": "prestadorRemitePresIdentificacion",
    "Prestador Remite Pres DESC": "prestadorRemitePresDesc",
    "Producto Pac Eps ID": "productoPacEpsId",
    "Producto Pac Eps DESC": "productoPacEpsDesc",
    "Producto Pac Eps Codigo_Op": "productoPacEpsCodigo",
    "Rol Afiliado EPS Descripcion": "rolAfiliadoDesc",
    "Rol Afiliado EPS Codigo_Rol_Afiliado_Op": "rolAfiliadoCodigo",
    "Usuario Txt ID": "usuarioTxt",
    "Cod Tratamiento RAF Op Id": "codTratamientoRaf",
    "Fecha Fin Tratamiento Id": "fechaFinTratamiento",
    "Fecha Inicio Tratamiento Id": "fechaInicioTratamiento",
    "Fecha Proxima Entrega Id": "fechaProximaEntrega",
    "Num Entregas Actuales Id": "numEntregasActuales",
    "Num Entregas Totales Id": "numEntregasTotales",
    "Mes Descripcion": "mesDescripcion",
}
COLUMNAS_FECHA = [
    "fechaAtencionPrestacion", "fechaEmisionAutorizacion", "fechaDigitacionAutorizacion",
    "fechaImpresion", "fechaVencimiento", "fechaNacimiento", "fechaFinTratamiento",
    "fechaInicioTratamiento", "fechaProximaEntrega",
]
COLUMNAS_ENTERAS = ["numEntregasActuales", "numEntregasTotales"]

MESES = {
    "ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
    "jul": 7, "ago": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dic": 12,
}


# ---------------------------------------------------------------------
# Utilidades de limpieza
# ---------------------------------------------------------------------
def parsear_columna_mes(nombre):
    """'Nov 2026' -> 2026-11-01 ; 'oct-26' -> 2026-10-01 ; otra cosa -> None"""
    m = re.fullmatch(r"\s*([A-Za-z]{3,4})[\s\-/\.]*(\d{2}|\d{4})\s*", str(nombre))
    if not m or m.group(1).lower() not in MESES:
        return None
    anio = int(m.group(2))
    anio = anio + 2000 if anio < 100 else anio
    return datetime(anio, MESES[m.group(1).lower()], 1).date()


def normalizar_encabezado(nombre):
    s = unicodedata.normalize("NFKD", str(nombre)).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"\s+", " ", s).strip().lower()


def a_fecha(serie):
    """Acepta 'dd/mm/yyyy' (CSV) y 'yyyy-mm-dd hh:mm:ss' (Excel). Vacios -> None."""
    s = serie.astype("string").str.strip()
    fecha = pd.to_datetime(s, format="%d/%m/%Y", errors="coerce")
    faltan = fecha.isna() & s.notna()
    if faltan.any():
        fecha[faltan] = pd.to_datetime(s[faltan], format="ISO8601", errors="coerce")
    return fecha.dt.date.astype(object).where(fecha.notna(), None)


def texto(serie):
    """Quita espacios y el apostrofo que Excel deja en codigos ('-2)."""
    s = serie.astype("string").str.strip().str.lstrip("'")
    return s.where(s.notna() & (s != ""), None)


# ---------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------
def buscar_archivo():
    """Archivo mas reciente en {PATH_DRIVE_SINCO}/<año>/<mes>/<RUTA_MES>. Revisa el año actual y el
    anterior (en enero el archivo puede seguir en la carpeta de diciembre)."""
    anio = datetime.now().year
    candidatos = []
    for a in (anio, anio - 1):
        patron = os.path.join(PATH_DRIVE_SINCO, str(a), "*", *RUTA_MES, "*")
        candidatos += [f for f in glob.glob(patron)
                       if re.match(PATRON_ARCHIVO, os.path.basename(f)) and not os.path.basename(f).startswith("~$")]
    if not candidatos:
        raise FileNotFoundError(f"No hay archivos {PATRON_ARCHIVO} en {PATH_DRIVE_SINCO}/<año>/*/{'/'.join(RUTA_MES)}")
    return max(candidatos, key=os.path.getmtime)


def leer_archivo(ruta):
    """El Excel pesa ~180 MB (600 mil+ filas). Se lee con calamine (openpyxl tarda mucho mas) y se arma
    en bloques de texto tipo Arrow para no reventar la memoria del servidor."""
    from python_calamine import CalamineWorkbook

    def a_texto(v):
        if v is None or v == "":
            return None
        if isinstance(v, float) and v.is_integer():
            return str(int(v))                                  # 43484034.0 -> 43484034
        if isinstance(v, (datetime, date)):
            return v.isoformat(sep=" ") if isinstance(v, datetime) else v.isoformat()
        return str(v)

    hoja = CalamineWorkbook.from_path(ruta).get_sheet_by_index(0)
    filas = hoja.iter_rows()
    encabezado = [str(c).strip() for c in next(filas)]
    bloques, bloque = [], []
    for fila in filas:
        bloque.append([a_texto(v) for v in fila])
        if len(bloque) == 100_000:
            bloques.append(pd.DataFrame(bloque, columns=encabezado, dtype="string[pyarrow]"))
            bloque = []
    if bloque:
        bloques.append(pd.DataFrame(bloque, columns=encabezado, dtype="string[pyarrow]"))
    del hoja, filas
    return pd.concat(bloques, ignore_index=True)


# ---------------------------------------------------------------------
# Transform
# ---------------------------------------------------------------------
def limpiar(df, ruta):
    df.columns = [str(c).strip() for c in df.columns]

    # 1. columnas pivote de mes -> mesReporte + cantidad
    columnas_mes = {c: parsear_columna_mes(c) for c in df.columns if parsear_columna_mes(c)}
    if not columnas_mes:
        raise ValueError("El archivo no trae columnas de mes (ej. 'Nov 2026' / 'oct-26')")
    valores = df[list(columnas_mes)].apply(pd.to_numeric, errors="coerce")
    marcadas = valores.notna().sum(axis=1)
    if (marcadas != 1).any():
        raise ValueError(f"{int((marcadas != 1).sum())} filas no tienen exactamente un mes marcado")
    df["mesReporte"] = valores.notna().idxmax(axis=1).map(columnas_mes)
    df["cantidad"] = valores.max(axis=1).astype("Int64")
    df = df.drop(columns=list(columnas_mes))

    # 2. renombrar a camelCase (sin tildes ni mayusculas, por si SINCO cambia algo)
    mapa = {normalizar_encabezado(k): v for k, v in COLUMNAS.items()}
    renombres, nuevas = {}, []
    for c in df.columns:
        if c in ("mesReporte", "cantidad"):
            continue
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

    df["archivoOrigen"] = os.path.basename(ruta)
    df["fechaCargue"] = pd.Timestamp.now(tz="UTC")
    return df[list(COLUMNAS.values()) + ["mesReporte", "cantidad", "archivoOrigen", "fechaCargue"]]


def esquema():
    campos = [bigquery.SchemaField(c, "DATE" if c in COLUMNAS_FECHA else "INT64" if c in COLUMNAS_ENTERAS else "STRING")
              for c in COLUMNAS.values()]
    return campos + [
        bigquery.SchemaField("mesReporte", "DATE"),
        bigquery.SchemaField("cantidad", "INT64"),
        bigquery.SchemaField("archivoOrigen", "STRING"),
        bigquery.SchemaField("fechaCargue", "TIMESTAMP"),
    ]


# ---------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------
def cargar(df):
    cliente = bigquery.Client(project=PROYECTO, location=UBICACION)   # usa GOOGLE_APPLICATION_CREDENTIALS
    destino = f"{PROYECTO}.{DATASET}.{TABLA}"
    staging = f"{PROYECTO}.{DATASET}._stg_{TABLA}"

    dataset = bigquery.Dataset(f"{PROYECTO}.{DATASET}")
    dataset.location = UBICACION
    cliente.create_dataset(dataset, exists_ok=True)

    tabla = bigquery.Table(destino, schema=esquema())
    tabla.time_partitioning = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.MONTH, field="mesReporte")
    tabla.clustering_fields = ["ipsBasicaCodigo", "prestacionCodigo"]
    cliente.create_table(tabla, exists_ok=True)

    cliente.load_table_from_dataframe(
        df, staging, job_config=bigquery.LoadJobConfig(schema=esquema(), write_disposition="WRITE_TRUNCATE"),
    ).result()

    columnas = ", ".join(f"`{f.name}`" for f in esquema())
    cliente.query(f"""
        BEGIN TRANSACTION;
        DELETE FROM `{destino}` WHERE mesReporte IN (SELECT DISTINCT mesReporte FROM `{staging}`);
        INSERT INTO `{destino}` ({columnas}) SELECT {columnas} FROM `{staging}`;
        COMMIT TRANSACTION;
    """).result()
    cliente.delete_table(staging, not_found_ok=True)
    return destino


# ---------------------------------------------------------------------
# Proceso
# ---------------------------------------------------------------------
def main(ruta=None):
    inicio = time.time()
    log.info("=" * 90)
    ruta = ruta or buscar_archivo()
    log.info(f"ETL consultas medicas SINCO | archivo: {ruta} | modificado {datetime.fromtimestamp(os.path.getmtime(ruta)):%Y-%m-%d %H:%M}")

    df = leer_archivo(ruta)
    log.info(f"Leidas {len(df)} filas en {time.time() - inicio:.1f}s")
    df = limpiar(df, ruta)
    for mes, filas in df.groupby("mesReporte").size().items():
        log.info(f"Mes {mes:%Y-%m} | filas {filas}")

    destino = cargar(df)
    log.info(f"Fin | {len(df)} filas cargadas en {destino} | duracion {time.time() - inicio:.1f}s")
    return len(df), destino


if __name__ == "__main__":
    try:
        filas, destino = main(sys.argv[1] if len(sys.argv) > 1 else None)
    except Exception as e:
        log.exception(f"ERROR -> {e!r}")
        sys.exit(1)
    # Ultima linea de la salida (formato estandar de los ETL: filas , tabla , fecha) -> la toma el DAG para el correo
    print(f"{filas} , {DATASET}.{TABLA} , {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", flush=True)