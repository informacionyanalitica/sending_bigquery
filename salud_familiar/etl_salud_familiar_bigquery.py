import sys, os
import pandas as pd
from datetime import datetime
from dateutil.relativedelta import relativedelta
from google.cloud import bigquery
from sqlalchemy import text
from dotenv import load_dotenv

# Carga el archivo .env
load_dotenv()

PATH_TOOLS = os.environ.get("PATH_TOOLS")
path = os.path.abspath(PATH_TOOLS)
sys.path.insert(1, path)
import func_process
import load_bigquery as loadbq

# ---------------------------------------------------------------------------
# PARÁMETROS
# ---------------------------------------------------------------------------
# Corre los martes a la 1 pm. La app carga los archivos de la semana anterior
# el lunes en la mañana (o el martes si es festivo), así que cada corrida reprocesa:
#   - el mes anterior: para cerrarlo con la última semana que llegó tarde
#   - el mes actual:   para que vaya avanzando semana a semana
# Cada mes se borra y se vuelve a insertar, así que no se duplica nada.
MESES_A_REPROCESAR = 2

project_id_product = 'ia-bigquery-397516'

TABLA_BIGQUERY_SALUD_FAMILIAR = f'{project_id_product}.salud_familiar.salud_familiar'
TABLA_BIGQUERY_RIPS = f'{project_id_product}.rips.rips_auditoria_poblacion_2'
TABLA_BIGQUERY_EMPLEADOS = f'{project_id_product}.empleados.historicos'
TABLA_BIGQUERY_PACIENTES = f'{project_id_product}.pacientes.capitas_poblaciones'
TABLA_MARIADB_SALUD_FAMILIAR = 'salud_familiar_poblacion'
SCHEMA_MARIADB = 'analitica'

CODIGOS_SALUD_FAMILIAR = ('50120','50122','890266','890366','50130','50132','890383','890283',
                          '50140','890350','890250','50380','50382','50150','890235','50190',
                          '890242','890342','37702','50450','50452','890294','890394','50170',
                          '50172','890280','890380','501701','501721','890281','890381')

CODIGOS_OBSTETRICIA = ('50380','50382','7000075','7000076','7000077','70100','70101')

NOMBRE_PRESTACION = {
    'Consultas MI': ('50120','50122','890266','890366'),
    'Consultas Pediatria': ('50130','50132','890383','890283'),
    'Consultas Ginecologia': ('50140','890350','890250'),
    'Consultas Obstetricia': ('50380','50382'),
    'Consultas Cirugia General': ('50150','890235'),
    'Consultas Dermatologia': ('50190','890242','890342'),
    'Consultas Psicologia': ('37702',),
    'Consultas Urologia': ('50450','50452','890294','890394'),
    'Consultas Ortopedia': ('50170','50172','890280','890380'),
    'Consultas Ortopedia infantil': ('501701','501721','890281','890381'),
}
MAPA_PRESTACION = {cod: nombre for nombre, cods in NOMBRE_PRESTACION.items() for cod in cods}

MAPA_SEDES = {'35': 'CENTRO', '1013': 'CALASANZ', '2136': 'NORTE',
              '115393': 'AVENIDA ORIENTAL', '2715': 'PAC'}


# ---------------------------------------------------------------------------
# FECHAS
# ---------------------------------------------------------------------------
def meses_a_procesar():
    hoy = pd.Timestamp(datetime.now()).normalize()
    return [hoy - relativedelta(months=i) for i in range(MESES_A_REPROCESAR - 1, -1, -1)]


def rango_mes(fecha):
    fecha = pd.Timestamp(fecha)
    fecha_capita = fecha.strftime('%Y-%m-15')
    fecha_i = fecha.strftime('%Y-%m-01 00:00:00')
    fecha_f = f"{fecha.strftime('%Y-%m')}-{fecha.days_in_month} 23:59:59"
    return fecha_capita, fecha_i, fecha_f


# ---------------------------------------------------------------------------
# CONSULTAS
# ---------------------------------------------------------------------------
def sql_capita_poblaciones(fecha_capita):
    # Si la cápita del mes aún no está cargada (inicio de mes), usa la más reciente anterior
    return f"""
        SELECT FECHA_CAPITA, NOMBRE_IPS, POBLACION_TOTAL, MENORES_A_18_ANOS,
               MAYORES_DE_18_ANOS, MUJERES_MAYORES_IGUAL_18_ANOS
        FROM `{TABLA_BIGQUERY_PACIENTES}`
        WHERE FECHA_CAPITA = (
            SELECT MAX(FECHA_CAPITA) FROM `{TABLA_BIGQUERY_PACIENTES}`
            WHERE DATE(FECHA_CAPITA) <= '{fecha_capita}'
        );
    """


def sql_salud_familiar(fecha_i, fecha_f):
    return f"""
        SELECT *
        FROM salud_familiar
        WHERE codigo_prestacion IN {CODIGOS_SALUD_FAMILIAR}
          AND fecha_emision_orden BETWEEN '{fecha_i}' AND '{fecha_f}'
        ORDER BY fecha_emision_orden ASC;
    """


def sql_rips_obstetricia(fecha_capita):
    return f"""
        SELECT *
        FROM `{TABLA_BIGQUERY_RIPS}`
        WHERE codigo_sura IN {CODIGOS_OBSTETRICIA}
          AND DATE(FECHA_CAPITA) = '{fecha_capita}'
        ORDER BY hora_fecha ASC;
    """


SQL_EMPLEADOS_GESTAL = f"""
    SELECT identificacion AS identificacion_profesional_remite,
           estado_activo,
           sede AS sede_gestal,
           cargo AS cargo_gestal
    FROM `{TABLA_BIGQUERY_EMPLEADOS}`
"""


# ---------------------------------------------------------------------------
# TRANSFORMACIONES
# ---------------------------------------------------------------------------
def transform_salud_familiar(df, fecha_capita):
    df.insert(0, 'FECHA_CAPITA', pd.to_datetime(fecha_capita))
    df.insert(1, 'NOMBRE_IPS', df['ips_atiende'].astype(str).map(MAPA_SEDES))
    df.insert(4, 'NOMBRE_PRESTACION', df['codigo_prestacion'].astype(str).map(MAPA_PRESTACION))
    return df


def transform_capita(df_capita, fecha_capita):
    # Fuerza la fecha del mes procesado (por si se usó la cápita de un mes anterior)
    df_capita['FECHA_CAPITA'] = pd.to_datetime(fecha_capita)
    return df_capita


def transform_rips_auditoria(df_rips, fecha_capita):
    columnas = ['FECHA_CAPITA', 'NOMBRE_IPS', 'poblacion_maternas']
    if df_rips is None or df_rips.empty:
        return pd.DataFrame([[pd.to_datetime(fecha_capita), 'COOPSANA IPS', 0]], columns=columnas)

    unicos = df_rips.drop_duplicates(subset=['identificacion_pac', 'fecha_capita'])
    df_maternas = (unicos.groupby('nombre_ips')
                   .agg(poblacion_maternas=('identificacion_pac', 'count'))
                   .reset_index()
                   .rename(columns={'nombre_ips': 'NOMBRE_IPS'}))
    total = pd.DataFrame([{'NOMBRE_IPS': 'COOPSANA IPS',
                           'poblacion_maternas': df_maternas['poblacion_maternas'].sum()}])
    df_maternas = pd.concat([df_maternas, total], ignore_index=True)
    df_maternas['FECHA_CAPITA'] = pd.to_datetime(fecha_capita)
    return df_maternas[columnas]


def estado_empleado(df, df_empleados):
    ids = df_empleados['identificacion_profesional_remite'].astype(str)
    estado = df_empleados['estado_activo'].astype(str)
    activos = set(ids[estado == '1'])
    conocidos = set(ids)
    def _estado(i):
        if i in activos:
            return 'ACTIVO'
        if i in conocidos:
            return 'INACTIVO'
        return 'EXTERNO'
    return df['identificacion_profesional_remite'].astype(str).apply(_estado)


def merge_poblaciones(df_capita, df_maternas, df_sf, df_empleados):
    df_capita_m = df_capita.merge(df_maternas, on=['FECHA_CAPITA', 'NOMBRE_IPS'], how='left')
    df = df_sf.merge(df_capita_m, how='left', on=['FECHA_CAPITA', 'NOMBRE_IPS'])

    for col in df.columns:
        if pd.api.types.is_numeric_dtype(df[col]):
            df[col] = df[col].fillna(0)
        elif not pd.api.types.is_datetime64_any_dtype(df[col]):
            df[col] = df[col].fillna('')

    coopsana = df_capita_m.loc[df_capita_m['NOMBRE_IPS'] == 'COOPSANA IPS', 'POBLACION_TOTAL']
    df['POBLACION_TOTAL_COOPSANA'] = coopsana.iloc[0] if not coopsana.empty else 0

    df = df.loc[:, ['FECHA_CAPITA', 'NOMBRE_IPS', 'fecha_emision_orden', 'codigo_prestacion',
                    'NOMBRE_PRESTACION', 'ips_atiende', 'identificacion_profesional_remite',
                    'nombre_medico_remite', 'identificacion_paciente', 'nombre_paciente', 'edad',
                    'sexo', 'telefono', 'codigo_dx', 'descripcion_dx',
                    'identificacion_medico_familia', 'nombre_medico_familia', 'numero_orden',
                    'POBLACION_TOTAL', 'MENORES_A_18_ANOS', 'MAYORES_DE_18_ANOS',
                    'MUJERES_MAYORES_IGUAL_18_ANOS', 'poblacion_maternas',
                    'POBLACION_TOTAL_COOPSANA']]
    df['poblacion_maternas'] = df['poblacion_maternas'].astype('int64')
    df['estado_empleado'] = estado_empleado(df, df_empleados)
    return df


def merge_empleados(df_empleados, df):
    df_empleados = df_empleados.copy()
    df_empleados['identificacion_profesional_remite'] = df_empleados['identificacion_profesional_remite'].astype(str)
    df['identificacion_profesional_remite'] = df['identificacion_profesional_remite'].astype(str)
    df_empleados = df_empleados.drop_duplicates(subset='identificacion_profesional_remite', keep='last')
    df = df.merge(df_empleados[['identificacion_profesional_remite', 'sede_gestal', 'cargo_gestal']],
                  on='identificacion_profesional_remite', how='left')
    df['sede_gestal'] = df['sede_gestal'].fillna('EXTERNO')
    df['cargo_gestal'] = df['cargo_gestal'].fillna('EXTERNO')
    return df


def convert_columns(df):
    df['FECHA_CAPITA'] = pd.to_datetime(df['FECHA_CAPITA'], errors='coerce')
    df['fecha_emision_orden'] = pd.to_datetime(df['fecha_emision_orden'], errors='coerce')
    edad = df['edad'].astype(str).str.replace(r'[a-zA-Z]', '', regex=True).str.strip().replace('', '0')
    df['edad'] = pd.to_numeric(edad, errors='coerce').fillna(0).astype(int)
    return df


# ---------------------------------------------------------------------------
# BORRADO DEL MES (para recargar sin duplicar)
# ---------------------------------------------------------------------------
def borrar_mes_bigquery(fecha_capita):
    client = bigquery.Client(project=project_id_product)
    sql = f"DELETE FROM `{TABLA_BIGQUERY_SALUD_FAMILIAR}` WHERE DATE(FECHA_CAPITA) = '{fecha_capita}'"
    client.query(sql).result()


def recargar_mes_mariadb(df, fecha_capita):
    """Borra el mes e inserta el df en UNA sola transacción: si el insert falla,
    el DELETE se revierte y el mes queda como estaba."""
    engine = func_process.create_engine_db('transaction', SCHEMA_MARIADB)
    sql = text(f"DELETE FROM {TABLA_MARIADB_SALUD_FAMILIAR} WHERE DATE(FECHA_CAPITA) = :fecha")
    with engine.begin() as conn:
        conn.execute(sql, {'fecha': fecha_capita})
        df.to_sql(TABLA_MARIADB_SALUD_FAMILIAR, con=conn, if_exists='append',
                  index=False, chunksize=20000)


# ---------------------------------------------------------------------------
# PROCESO POR MES
# ---------------------------------------------------------------------------
def procesar_mes(mes, df_empleados):
    fecha_capita, fecha_i, fecha_f = rango_mes(mes)

    df_sf = func_process.load_df_server(sql_salud_familiar(fecha_i, fecha_f), 'reportes')
    if df_sf is None:
        # load_df_server devuelve None cuando la consulta falla
        raise RuntimeError(f"[{fecha_capita}] Error consultando reportes.salud_familiar")
    if df_sf.empty:
        print(f"[{fecha_capita}] Sin datos en salud_familiar, no se toca el mes")
        return 0

    df_capita = loadbq.read_data_bigquery(sql_capita_poblaciones(fecha_capita), TABLA_BIGQUERY_PACIENTES)
    df_rips = loadbq.read_data_bigquery(sql_rips_obstetricia(fecha_capita), TABLA_BIGQUERY_RIPS)

    df_sf = transform_salud_familiar(df_sf, fecha_capita)
    df_capita = transform_capita(df_capita, fecha_capita)
    df_maternas = transform_rips_auditoria(df_rips, fecha_capita)

    df = merge_poblaciones(df_capita, df_maternas, df_sf, df_empleados)
    df = merge_empleados(df_empleados, df)
    df = convert_columns(df)

    # Borrar y volver a cargar el mes
    recargar_mes_mariadb(df, fecha_capita)
    borrar_mes_bigquery(fecha_capita)
    loadbq.load_data_bigquery(df, TABLA_BIGQUERY_SALUD_FAMILIAR, 'WRITE_APPEND')

    print(f"[{fecha_capita}] Recargado: {len(df)} filas")
    return len(df)


def main():
    df_empleados = loadbq.read_data_bigquery(SQL_EMPLEADOS_GESTAL, TABLA_BIGQUERY_EMPLEADOS)
    total = 0
    for mes in meses_a_procesar():
        total += procesar_mes(mes, df_empleados)

    # Última línea: la lee el DAG (email_notification) -> "total,tabla,fecha"
    print(f"{total},{TABLA_BIGQUERY_SALUD_FAMILIAR},{datetime.now().strftime('%Y-%m-%d')}")


if __name__ == '__main__':
    main()