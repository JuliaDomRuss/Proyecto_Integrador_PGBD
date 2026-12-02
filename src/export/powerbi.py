from pathlib import Path


COORDENADAS = {
    "Irak": (33.31, 44.37),
    "Estados Unidos": (38.90, -77.04),
    "México": (19.43, -99.13),
    "Grecia": (37.98, 23.73),
    "Túnez": (36.81, 10.18),
    "África Occidental": (8.46, -11.78),
    "Reino Unido": (51.51, -0.13),
    "Estados Unidos / China": (38.90, -77.04),
    "Norteamérica": (19.43, -99.13),
    "Ucrania": (50.45, 30.52),
    "Israel / Gaza": (31.50, 34.47),
    "Mundial": (None, None),
}

NOMBRES_PARA_POWERBI = {
    "Total": "IGAE_TOTAL",
    "Actividades primarias": "IGAE_PRIMARIAS",
    "Actividades secundarias": "IGAE_SECUNDARIAS",
    "Actividades terciarias": "IGAE_TERCIARIAS",
    "VAR_M_Total": "VAR_M_IGAE_TOTAL",
    "VAR_A_Total": "VAR_A_IGAE_TOTAL",
}


def agregar_coordenadas(eventos):
    lugares_sin_coordenadas = set(eventos["localizacion"]) - set(COORDENADAS)
    if lugares_sin_coordenadas:
        raise ValueError(f"[EXPORT] Faltan coordenadas para: {sorted(lugares_sin_coordenadas)}")

    eventos["LATITUD"] = eventos["localizacion"].map(lambda lugar: COORDENADAS[lugar][0])
    eventos["LONGITUD"] = eventos["localizacion"].map(lambda lugar: COORDENADAS[lugar][1])
    return eventos


def guardar_para_powerbi(df_panel, df_eventos, carpeta):
    print(f"[EXPORT] Guardando archivos para Power BI en {carpeta}")
    carpeta = Path(carpeta)
    carpeta.mkdir(parents=True, exist_ok=True)

    panel = df_panel.toPandas().rename(columns=NOMBRES_PARA_POWERBI)
    eventos = agregar_coordenadas(df_eventos.toPandas())

    panel.to_parquet(carpeta / "panel_dashboard.parquet", index=False, engine="pyarrow")
    eventos.to_parquet(carpeta / "eventos_dashboard.parquet", index=False, engine="pyarrow")

    return len(panel), len(eventos)
