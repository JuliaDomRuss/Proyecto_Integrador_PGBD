from pyspark.sql import Window
from pyspark.sql import functions as F


SERIES_CON_VARIACION = ["TC_CIERRE", "SP500_CIERRE", "VIX_CIERRE", "Total", "INPC"]
UMBRAL_ANOMALIA = 2


def agregar_variaciones(df, columnas=SERIES_CON_VARIACION):
    print("[TRANSFORM] Calculando variaciones mensuales y anuales")
    orden_por_mes = Window.orderBy("PERIODO")

    for columna in columnas:
        valor_mes_anterior = F.lag(columna, 1).over(orden_por_mes)
        valor_anio_anterior = F.lag(columna, 12).over(orden_por_mes)

        df = (
            df
            .withColumn(f"VAR_M_{columna}", (F.col(columna) / valor_mes_anterior - 1) * 100)
            .withColumn(f"VAR_A_{columna}", (F.col(columna) / valor_anio_anterior - 1) * 100)
        )

    return df


def agregar_zscore(df, columna, nombre):
    print(f"[TRANSFORM] Calculando z-score de {columna}")
    todo_el_periodo = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    promedio = F.avg(columna).over(todo_el_periodo)
    desviacion = F.stddev(columna).over(todo_el_periodo)

    columna_z = f"Z_{nombre}"
    es_anomalo = F.abs(F.col(columna_z)) > UMBRAL_ANOMALIA

    return (
        df
        .withColumn(columna_z, (F.col(columna) - promedio) / desviacion)
        .withColumn(f"ANOMALO_{nombre}", F.coalesce(es_anomalo, F.lit(False)))
    )


def preparar_eventos(df_eventos):
    print("[TRANSFORM] Convirtiendo fechas de eventos y creando PERIODO")
    return (
        df_eventos
        .withColumn("FECHA", F.to_date(F.col("fecha"), "yyyy-MM-dd"))
        .withColumn("PERIODO", F.trunc(F.col("FECHA"), "month"))
    )


def agrupar_eventos_por_mes(df_eventos):
    print("[TRANSFORM] Agrupando eventos por mes para mantener la relación 1:1")
    return (
        df_eventos
        .groupBy("PERIODO")
        .agg(
            F.concat_ws(" | ", F.collect_list("descripcion")).alias("EVENTOS"),
            F.count("*").alias("NUM_EVENTOS"),
        )
    )


def unir_eventos(df_panel, df_eventos_por_mes):
    print("[TRANSFORM] Uniendo eventos al panel mensual (left join)")
    return (
        df_panel
        .join(F.broadcast(df_eventos_por_mes), on="PERIODO", how="left")
        .withColumn("NUM_EVENTOS", F.coalesce(F.col("NUM_EVENTOS"), F.lit(0)))
        .orderBy("PERIODO")
    )


def calcular_reaccion_eventos(df_eventos, df_panel):
    print("[TRANSFORM] Calculando la reacción del peso en el mes de cada evento y el siguiente")
    orden_por_mes = Window.orderBy("PERIODO")

    reaccion_mensual = (
        df_panel
        .select("PERIODO", "TC_CIERRE", "VIX_CIERRE", "VAR_M_TC_CIERRE", "VAR_M_SP500_CIERRE", "Z_TC")
        .withColumn("VAR_M_TC_MES_SIGUIENTE", F.lead("VAR_M_TC_CIERRE", 1).over(orden_por_mes))
        .withColumn("Z_TC_MES_SIGUIENTE", F.lead("Z_TC", 1).over(orden_por_mes))
        .withColumn("INTENSIDAD", F.greatest(F.abs(F.col("Z_TC")), F.abs(F.col("Z_TC_MES_SIGUIENTE"))))
        .drop("Z_TC_MES_SIGUIENTE")
    )

    return (
        df_eventos
        .join(F.broadcast(reaccion_mensual), on="PERIODO", how="left")
        .orderBy("FECHA")
    )
