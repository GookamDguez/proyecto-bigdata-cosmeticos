"""
Funciones compartidas de las fases 3 y 4.

Las usan el notebook notebooks/03_modelado_evaluacion.ipynb (para entrenar
y evaluar) y el prototipo app/app_conversion.py (para puntuar sesiones y
asignar segmentos). Así, la transformación de los datos es exactamente la
misma al entrenar y al usar los modelos.

Contenido
---------
- PREDICTORES y sus grupos: variables que usa el modelo de clasificación.
  Todas se conocen en el momento del primer carrito de la sesión (punto de
  observación) o antes, para evitar la fuga de información.
- preparar_predictores(): agrega los atributos derivados del modelo.
- VARIABLES_SEGMENTACION y preparar_segmentacion(): variables del
  agrupamiento de compradores (recencia, frecuencia, monto, sesiones y
  tasa de retiro del carrito).
- cargar_artefactos(), puntuar_sesiones() y asignar_segmentos(): uso de
  los modelos guardados en la carpeta modelos/.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl

RAIZ = Path(__file__).resolve().parents[1]
MODELOS = RAIZ / "modelos"

# ----------------------------------------------------------------------
# Clasificación: ¿la sesión con carrito terminará en compra?
# ----------------------------------------------------------------------

# Variables de la tabla de sesiones que se conocen en el punto de
# observación (primer evento cart de la sesión) o antes.
COLUMNAS_ENTRADA = [
    "vistas_antes_carrito",
    "productos_vistos_antes_carrito",
    "precio_medio_vistas_antes_carrito",
    "precio_primer_carrito",
    "seg_hasta_primer_carrito",
    "hora_primer_carrito",
    "dia_semana_primer_carrito",
    "marca_desconocida_primer_carrito",
    "categoria_primer_carrito",
    "sesiones_previas_usuario",
    "compras_previas_usuario",
    "dias_desde_sesion_previa",
]

# Grupos de predictores según el tratamiento que reciben en el modelo.
PRED_CONTEO = [            # asimétricas: log(1 + x) en el modelo lineal
    "vistas_antes_carrito",
    "productos_vistos_antes_carrito",
    "precio_medio_vistas_antes_carrito",
    "precio_primer_carrito",
    "seg_hasta_primer_carrito",
    "sesiones_previas_usuario",
    "compras_previas_usuario",
    "dias_desde_sesion_previa",
]
PRED_PROPORCION = ["tasa_compra_previa"]
PRED_BINARIOS = ["marca_desconocida_primer_carrito", "sin_vistas_previas",
                 "primera_sesion"]
PRED_CICLICOS = ["hora_primer_carrito", "dia_semana_primer_carrito"]
PRED_CATEGORICOS = ["categoria_primer_carrito"]
PREDICTORES = (PRED_CONTEO + PRED_PROPORCION + PRED_BINARIOS
               + PRED_CICLICOS + PRED_CATEGORICOS)


def preparar_predictores(sesiones: pl.DataFrame | pd.DataFrame) -> pd.DataFrame:
    """Devuelve un DataFrame de pandas con las columnas de PREDICTORES.

    Atributos derivados (todos con información anterior al primer carrito):
      sin_vistas_previas  = la sesión no tuvo vistas antes del primer carrito
      primera_sesion      = el usuario no tiene sesiones terminadas antes
      tasa_compra_previa  = compras previas / sesiones previas (0 si no hay)
    La categoría se trata como texto, porque category_id es un código y no
    una magnitud.
    """
    if isinstance(sesiones, pd.DataFrame):
        sesiones = pl.from_pandas(sesiones)
    faltan = [c for c in COLUMNAS_ENTRADA if c not in sesiones.columns]
    if faltan:
        raise ValueError(f"Faltan columnas para puntuar: {faltan}")
    df = sesiones.select(COLUMNAS_ENTRADA).with_columns(
        (pl.col("vistas_antes_carrito") == 0).cast(pl.Int8).alias("sin_vistas_previas"),
        (pl.col("sesiones_previas_usuario") == 0).cast(pl.Int8).alias("primera_sesion"),
        pl.when(pl.col("sesiones_previas_usuario") > 0)
        .then(pl.col("compras_previas_usuario") / pl.col("sesiones_previas_usuario"))
        .otherwise(0.0).alias("tasa_compra_previa"),
        pl.col("marca_desconocida_primer_carrito").cast(pl.Int8),
        pl.col("categoria_primer_carrito").cast(pl.String),
    )
    pdf = df.select(PREDICTORES).to_pandas()
    for c in PRED_CONTEO + PRED_PROPORCION:
        pdf[c] = pdf[c].astype("float64")
    return pdf


# ----------------------------------------------------------------------
# Segmentación de compradores
# ----------------------------------------------------------------------

VARIABLES_SEGMENTACION = [
    "recencia_dias",          # días desde la última compra hasta el 1/3/2020
    "log_frecuencia",         # log(1 + sesiones con compra)
    "log_monto",              # log(1 + monto total comprado)
    "log_sesiones",           # log(1 + sesiones totales)
    "tasa_retiro",            # retiros del carrito / adiciones (máx. 2)
]
TOPE_TASA_RETIRO = 2.0        # percentil 99 de los compradores


def preparar_segmentacion(usuarios: pl.DataFrame | pd.DataFrame) -> pd.DataFrame:
    """Transforma la tabla de usuarios en las variables del agrupamiento.

    Requiere: recencia_dias, sesiones_con_compra, monto_total,
    total_sesiones y tasa_retiro. La tasa de retiro vacía (usuario sin
    carritos) se toma como 0 y se recorta en TOPE_TASA_RETIRO; las
    variables de conteo y monto se transforman con log(1 + x) porque tienen
    colas largas.
    """
    if isinstance(usuarios, pd.DataFrame):
        usuarios = pl.from_pandas(usuarios)
    return usuarios.select(
        pl.col("recencia_dias").cast(pl.Float64),
        pl.col("sesiones_con_compra").cast(pl.Float64).log1p().alias("log_frecuencia"),
        pl.col("monto_total").cast(pl.Float64).log1p().alias("log_monto"),
        pl.col("total_sesiones").cast(pl.Float64).log1p().alias("log_sesiones"),
        pl.col("tasa_retiro").cast(pl.Float64).fill_null(0.0)
        .clip(0.0, TOPE_TASA_RETIRO).alias("tasa_retiro"),
    ).to_pandas()


# ----------------------------------------------------------------------
# Uso de los modelos guardados (despliegue)
# ----------------------------------------------------------------------

def cargar_artefactos(carpeta: Path = MODELOS) -> dict:
    """Carga el modelo de conversión, la segmentación y sus metadatos."""
    import joblib

    carpeta = Path(carpeta)
    with open(carpeta / "metadatos.json", encoding="utf-8") as f:
        metadatos = json.load(f)
    return {
        "modelo": joblib.load(carpeta / "modelo_conversion.joblib"),
        "segmentacion": joblib.load(carpeta / "segmentacion.joblib"),
        "metadatos": metadatos,
    }


def prioridad(probabilidad: np.ndarray, cortes: dict) -> np.ndarray:
    """Asigna la prioridad de seguimiento según los cortes de validación."""
    p = np.asarray(probabilidad)
    return np.where(p >= cortes["alta"], "Alta",
                    np.where(p >= cortes["media"], "Media", "Baja"))


def puntuar_sesiones(sesiones: pl.DataFrame | pd.DataFrame,
                     artefactos: dict) -> pd.DataFrame:
    """Probabilidad de compra y prioridad para sesiones con carrito.

    Devuelve las columnas probabilidad_compra, compra_predicha (según el
    umbral elegido en validación) y prioridad (Alta, Media o Baja).
    """
    X = preparar_predictores(sesiones)
    meta = artefactos["metadatos"]["clasificacion"]
    prob = artefactos["modelo"].predict_proba(X)[:, 1]
    return pd.DataFrame({
        "probabilidad_compra": prob,
        "compra_predicha": (prob >= meta["umbral"]).astype(int),
        "prioridad": prioridad(prob, meta["cortes_prioridad"]),
    })


def asignar_segmentos(usuarios: pl.DataFrame | pd.DataFrame,
                      artefactos: dict) -> pd.DataFrame:
    """Segmento de cada comprador según el modelo K-means guardado."""
    seg = artefactos["segmentacion"]
    Z = seg["escalador"].transform(preparar_segmentacion(usuarios)[VARIABLES_SEGMENTACION])
    etiquetas = seg["kmeans"].predict(Z)
    nombres = seg["nombres"]
    return pd.DataFrame({
        "segmento_id": etiquetas,
        "segmento": [nombres[int(e)] for e in etiquetas],
    })
