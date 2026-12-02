import os
import sys

from pyspark.sql import SparkSession

from src.export.powerbi import guardar_para_powerbi
from src.ingestion.extract import extract_eventos
from src.quality.validate import validate_eventos_input, validate_prepared_monthly
from src.transformations.indicadores import (
    agregar_variaciones,
    agregar_zscore,
    agrupar_eventos_por_mes,
    calcular_reaccion_eventos,
    preparar_eventos,
    unir_eventos,
)

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


PANEL_PATH = "data/processed/proyecto_integrado_mensual.parquet"
EVENTOS_PATH = "eventos_historicos.csv"
SALIDA_POWERBI = "data/processed/powerbi"


def run_dashboard(spark, panel_path=PANEL_PATH, eventos_path=EVENTOS_PATH, salida=SALIDA_POWERBI):
    spark.sparkContext.setJobGroup("DASHBOARD_POWERBI", "Preparación de datos para Power BI")
    print("=== INICIO PREPARACIÓN DEL DASHBOARD ===")

    panel = spark.read.parquet(panel_path)
    validate_prepared_monthly(panel, "PANEL")
    meses_en_panel = panel.count()
    print(f"[EXTRACT] Panel mensual: {meses_en_panel} meses")

    eventos = extract_eventos(spark, eventos_path)
    validate_eventos_input(eventos)
    eventos = preparar_eventos(eventos)

    eventos_por_mes = agrupar_eventos_por_mes(eventos)
    validate_prepared_monthly(eventos_por_mes, "EVENTOS_POR_MES")

    panel = agregar_variaciones(panel)
    panel = agregar_zscore(panel, "VAR_M_TC_CIERRE", "TC")
    panel = agregar_zscore(panel, "VAR_M_SP500_CIERRE", "SP500")
    panel = unir_eventos(panel, eventos_por_mes).cache()

    validate_prepared_monthly(panel, "PANEL_DASHBOARD")
    if panel.count() != meses_en_panel:
        raise ValueError(
            f"[VALIDATE] El join cambió el número de meses: antes={meses_en_panel}, después={panel.count()}"
        )

    eventos = calcular_reaccion_eventos(eventos, panel)
    meses, total_eventos = guardar_para_powerbi(panel, eventos, salida)
    panel.unpersist()

    print(f"[OK] {meses} meses y {total_eventos} eventos listos en {salida}/")
    print("=== FIN PREPARACIÓN DEL DASHBOARD ===")


def main():
    spark = (
        SparkSession.builder
        .appName("ProyectoIntegrador_Dashboard")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run_dashboard(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
