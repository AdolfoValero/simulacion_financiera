"""
Fase de KPIs
============
Calcula estadísticas resumen a partir del Delta Lake (vía Trino) y las
persiste en PostgreSQL, para que Superset las consuma directamente como
fuente de datos (en vez de recalcular agregaciones pesadas sobre Delta
en cada refresco de dashboard).

Arquitectura que asume este script (ajustable por variables de entorno):

    Delta Lake (MinIO)  --Trino-->  este script  --Postgres-->  Superset
       bronze/silver                 (agregaciones)              (dashboards)

- Trino: se consulta con el mismo catálogo/esquema que ya usa el servicio
  `sql_scheduler` del docker-compose (TRINO_CATALOG=delta, TRINO_SCHEMA=default).
- Postgres: se usa el mismo contenedor `nodo_postgres` que ya aloja el
  metastore de Hive y la metadata de Superset, pero en una base de datos /
  esquema NUEVO ("kpis") para no mezclarlo con esos otros usos internos.
- Superset: se conecta directo a esa base `kpis` de Postgres como un nuevo
  "Database" (no a Trino), así las gráficas cargan rápido sobre tablas ya
  agregadas en vez de recalcular sobre millones de filas de Delta.

SUPUESTOS A REVISAR (nombres reales pueden variar en tu catálogo de Trino):
  - Existe una tabla de clientes con scoring ya registrada en Trino
    (resultado de Perfilamiento_Clientes_y_Scoring_Spark.py, columna
    `prediction` = cluster de KMeans, `h3_index_res8`, `cve_ent`, etc).
  - Existe una tabla de historial crediticio con las columnas AML/PLD
    vistas en Generacion_Clientes_Credito_Historial_*.R / Funciones_*.py
    (saldo, pago, mora, score, producto, fecha, Alerta_Estructuracion,
    Riesgo_IP_Geo, Alerta_In_Out, es_anomalia, Ind_PEP,
    Ind_Cuenta_Concentradora, Ind_Robo_Identidad, Score_PLD).
  - Si esas tablas todavía no están registradas como tablas de Trino
    (CREATE TABLE ... USING delta LOCATION 's3a://...'), este script
    fallará con "Table not found": hay que registrarlas una vez en Hive
    Metastore antes de correr esto (ver nota al final del archivo).

Dependencias: pandas, sqlalchemy, sqlalchemy-trino, psycopg2-binary
    pip install pandas sqlalchemy sqlalchemy-trino psycopg2-binary
"""

import os
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import create_engine, text
from trino.sqlalchemy import URL as TrinoURL

# ---------------------------------------------------------------------------
# 1. CONFIGURACIÓN
# ---------------------------------------------------------------------------

# Trino: mismos nombres de variable que ya usa el servicio sql_scheduler
TRINO_HOST = os.getenv("TRINO_HOST", "trino")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))
TRINO_USER = os.getenv("TRINO_USER", "kpis_job")
TRINO_CATALOG = os.getenv("TRINO_CATALOG", "delta")
TRINO_SCHEMA = os.getenv("TRINO_SCHEMA", "default")

# Postgres destino para los KPIs (base nueva, separada de hive_metastore/superset)
PG_HOST = os.getenv("KPI_PG_HOST", "postgres")
PG_PORT = os.getenv("KPI_PG_PORT", "5432")
PG_DB = os.getenv("KPI_PG_DB", "kpis")
PG_USER = os.getenv("KPI_PG_USER", "hive")
PG_PASSWORD = os.getenv("KPI_PG_PASSWORD", "hive")
PG_SCHEMA = os.getenv("KPI_PG_SCHEMA", "kpis")

# Nombres de tabla tal como quedaron registradas en Trino (ajustar si difieren)
TBL_CLIENTES = os.getenv("KPI_TBL_CLIENTES", "clientes_scoring")
TBL_HISTORIAL = os.getenv("KPI_TBL_HISTORIAL", "historial")

# Cuántas zonas H3 top conservar en el KPI territorial (para no inflar Postgres)
TOP_N_ZONAS_H3 = int(os.getenv("KPI_TOP_N_ZONAS_H3", "500"))

RUN_TS = datetime.now(timezone.utc)
RUN_DATE = RUN_TS.date().isoformat()


def trino_engine():
    url = TrinoURL(
        host=TRINO_HOST,
        port=TRINO_PORT,
        user=TRINO_USER,
        catalog=TRINO_CATALOG,
        schema=TRINO_SCHEMA,
    )
    return create_engine(url)


def postgres_engine():
    return create_engine(
        f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    )


def leer_trino(engine, sql: str) -> pd.DataFrame:
    return pd.read_sql(text(sql), engine)


def preparar_esquema_destino(pg_engine) -> None:
    with pg_engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {PG_SCHEMA}"))


def escribir_kpi(pg_engine, df: pd.DataFrame, nombre_tabla: str, modo: str = "replace") -> None:
    if df.empty:
        print(f"[AVISO] {nombre_tabla}: 0 filas devueltas por Trino, se omite la escritura.")
        return
    df = df.copy()
    df["fecha_calculo"] = RUN_DATE
    df.to_sql(
        nombre_tabla,
        pg_engine,
        schema=PG_SCHEMA,
        if_exists=modo,
        index=False,
        method="multi",
        chunksize=5000,
    )
    print(f"[OK] {nombre_tabla}: {len(df):,} filas -> {PG_SCHEMA}.{nombre_tabla}")


# ---------------------------------------------------------------------------
# 2. DEFINICIÓN DE KPIs
#    (cada función regresa un DataFrame pequeño/agregado, listo para Superset)
# ---------------------------------------------------------------------------

def kpi_resumen_nacional(engine) -> pd.DataFrame:
    """Una sola fila con el estado global de la cartera de clientes."""
    sql = f"""
        SELECT
            COUNT(DISTINCT id_cliente)                                    AS total_clientes,
            AVG(ingreso_mensual)                                          AS ingreso_prom,
            AVG(gasto_mensual)                                            AS gasto_prom,
            AVG(capacidad_ahorro)                                         AS ahorro_prom,
            AVG(CAST(prediction AS DOUBLE))                               AS cluster_prom,
            SUM(CASE WHEN "Ind_PEP" = 1 THEN 1 ELSE 0 END)                AS total_pep,
            SUM(CASE WHEN "Ind_Cuenta_Concentradora" = 1 THEN 1 ELSE 0 END) AS total_concentradoras,
            SUM(CASE WHEN "Ind_Robo_Identidad" = 1 THEN 1 ELSE 0 END)     AS total_robo_identidad
        FROM {TBL_CLIENTES}
    """
    return leer_trino(engine, sql)


def kpi_por_entidad(engine) -> pd.DataFrame:
    """Un renglón por entidad (CVE_ENT) — para mapas/choropleth en Superset."""
    sql = f"""
        SELECT
            cve_ent,
            COUNT(DISTINCT id_cliente)        AS total_clientes,
            AVG(ingreso_mensual)              AS ingreso_prom,
            AVG(capacidad_ahorro)             AS ahorro_prom,
            AVG(CAST("Score_PLD" AS DOUBLE))  AS score_pld_prom
        FROM {TBL_CLIENTES}
        GROUP BY cve_ent
        ORDER BY cve_ent
    """
    return leer_trino(engine, sql)


def kpi_cartera_por_producto(engine) -> pd.DataFrame:
    """Salud de la cartera (saldo, mora, score) desglosada por producto."""
    sql = f"""
        SELECT
            producto,
            COUNT(*)                                       AS num_registros,
            COUNT(DISTINCT id_cliente)                      AS clientes_activos,
            SUM(saldo)                                      AS saldo_total,
            AVG(saldo)                                      AS saldo_promedio,
            AVG(CAST(score AS DOUBLE))                      AS score_promedio,
            AVG(CASE WHEN mora > 0 THEN 1.0 ELSE 0.0 END)   AS tasa_mora,
            SUM(pago)                                       AS pago_total
        FROM {TBL_HISTORIAL}
        GROUP BY producto
        ORDER BY saldo_total DESC
    """
    return leer_trino(engine, sql)


def kpi_alertas_aml_mensual(engine) -> pd.DataFrame:
    """Serie mensual de señales AML/PLD — para la gráfica de tendencia."""
    sql = f"""
        SELECT
            SUBSTR(fecha, 1, 7)                                           AS anio_mes,
            COUNT(*)                                                      AS num_movimientos,
            SUM(CASE WHEN "Alerta_Estructuracion" = 1 THEN 1 ELSE 0 END)  AS alertas_estructuracion,
            SUM(CASE WHEN "Riesgo_IP_Geo" = 1 THEN 1 ELSE 0 END)          AS alertas_ip_geo,
            SUM(CASE WHEN "Alerta_In_Out" = 1 THEN 1 ELSE 0 END)         AS alertas_in_out,
            SUM(CASE WHEN es_anomalia > 0 THEN 1 ELSE 0 END)              AS casos_anomalia
        FROM {TBL_HISTORIAL}
        GROUP BY SUBSTR(fecha, 1, 7)
        ORDER BY anio_mes
    """
    return leer_trino(engine, sql)


def kpi_zonas_h3(engine, top_n: int = TOP_N_ZONAS_H3) -> pd.DataFrame:
    """Top zonas (hexágonos H3 res. 8) por densidad de clientes — para el mapa."""
    sql = f"""
        SELECT
            h3_index_res8,
            COUNT(DISTINCT id_cliente)        AS densidad_clientes,
            AVG(ingreso_mensual)              AS ingreso_zona,
            AVG(CAST(prediction AS DOUBLE))   AS cluster_prom
        FROM {TBL_CLIENTES}
        WHERE h3_index_res8 IS NOT NULL
        GROUP BY h3_index_res8
        ORDER BY densidad_clientes DESC
        LIMIT {top_n}
    """
    return leer_trino(engine, sql)


# ---------------------------------------------------------------------------
# 3. ORQUESTACIÓN
# ---------------------------------------------------------------------------

KPIS_A_CALCULAR = [
    ("kpi_resumen_nacional", kpi_resumen_nacional),
    ("kpi_por_entidad", kpi_por_entidad),
    ("kpi_cartera_por_producto", kpi_cartera_por_producto),
    ("kpi_alertas_aml_mensual", kpi_alertas_aml_mensual),
    ("kpi_zonas_h3", kpi_zonas_h3),
]


def main() -> None:
    print(f"=== Fase de KPIs — corrida {RUN_TS.isoformat()} ===")
    print(f"Trino:    {TRINO_CATALOG}.{TRINO_SCHEMA} @ {TRINO_HOST}:{TRINO_PORT}")
    print(f"Postgres: {PG_SCHEMA} @ {PG_HOST}:{PG_PORT}/{PG_DB}")

    trino_eng = trino_engine()
    pg_eng = postgres_engine()
    preparar_esquema_destino(pg_eng)

    errores = []
    for nombre_tabla, funcion in KPIS_A_CALCULAR:
        try:
            df = funcion(trino_eng)
            escribir_kpi(pg_eng, df, nombre_tabla)
        except Exception as exc:  # noqa: BLE001 — queremos seguir con el resto de KPIs
            print(f"[ERROR] {nombre_tabla}: {exc}")
            errores.append(nombre_tabla)

    print("=== Fase de KPIs completada "
          f"({len(KPIS_A_CALCULAR) - len(errores)}/{len(KPIS_A_CALCULAR)} KPIs OK) ===")
    if errores:
        print(f"KPIs con error: {', '.join(errores)}")


if __name__ == "__main__":
    main()


# -----------------------------------------------------------------------------
# NOTA — si Trino todavía no "ve" las tablas de Delta:
#
# El catálogo delta.properties de este proyecto apunta al warehouse de MinIO,
# pero Trino necesita que cada tabla esté registrada en el Hive Metastore
# (no basta con que el parquet/Delta exista en el storage). Si al correr este
# script ves errores "Table '...' does not exist", regístralas una vez desde
# el propio Trino (por ejemplo con el cliente `trino` o desde el notebook de
# spark_etl), algo como:
#
#   CREATE TABLE delta.default.clientes_scoring
#   WITH (location = 's3a://datalake/silver/analisis/clientes_scoring')
#
#   CREATE TABLE delta.default.historial
#   WITH (location = 's3a://datalake/bronze/historial')
#
# (ajusta location a tus rutas reales — ver PHASE05_CLIENTES_PATH/
#  PHASE05_HISTORIAL_PATH/PHASE05_OUTPUT_PATH en el docker-compose).
# -----------------------------------------------------------------------------
