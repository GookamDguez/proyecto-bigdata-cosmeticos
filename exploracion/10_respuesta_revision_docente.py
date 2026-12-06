"""
10 - RESPUESTA A LAS OBSERVACIONES DEL DOCENTE (fases 1 y 2).

Qué hace
--------
Genera, con los datos completos, las evidencias que pidió el docente en la
retroalimentación de la primera entrega. Cada sección guarda sus tablas en
reports/tablas/10_*.csv y las imprime en pantalla.

  A. Conversión por categoría y por marca, con intervalos de confianza
     (Wilson, 95 %).                                 -> observaciones 1 y 2
  B. Abandono por sesión frente a abandono real del cliente (compras que
     se completan en otra sesión).                   -> observación 3
  C. Colas largas y posible actividad automatizada (bots).
                                                     -> observación 4
  D. Sensibilidad frente a la eliminación de duplicados exactos: con,
     sin y «sin salvo compras». Compara indicadores, el modelo guardado y
     la segmentación guardada.                       -> observación 5
  E. Imputación de precios 0 sin usar información futura: compara la
     mediana de todo el periodo (la que se usó) con la mediana de los
     meses anteriores.                               -> observación 6

Reutiliza las funciones de exploracion/06_tablas_analiticas.py y de
src/prediccion.py, así que las cifras son comparables con el informe.

Entradas:  data/processed/<fuente>/eventos.parquet, productos.parquet,
           sesiones.parquet, usuarios.parquet
           modelos/ (opcional: para las pruebas con el modelo guardado)
Salidas:   reports/tablas/10_*.csv

Uso
---
    python exploracion/10_respuesta_revision_docente.py --fuente completo
    python exploracion/10_respuesta_revision_docente.py --fuente completo --secciones A B C
    python exploracion/10_respuesta_revision_docente.py --fuente muestra      # prueba rápida

Las secciones D y E reconstruyen la tabla de sesiones varias veces: con los
datos completos pueden tardar varios minutos cada una.
"""

import argparse
import importlib.util
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))
from config import FUENTES, TABLAS, carpeta_procesado, relativa  # noqa: E402

# Se reutilizan las funciones de la fase 2 (el nombre del archivo empieza
# con un número, así que no se puede importar con «import»).
_spec = importlib.util.spec_from_file_location(
    "tablas_analiticas", Path(__file__).with_name("06_tablas_analiticas.py"))
ta = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ta)

MODELOS = RAIZ / "modelos"
VENTANA_DIAS = 7            # seguimiento para el abandono real del cliente
MIN_SESIONES_GRUPO = 1000   # grupos más pequeños no se reportan
TOP_GRUPOS = 15


# ----------------------------------------------------------------------
# Utilidades
# ----------------------------------------------------------------------

def wilson(k, n, z: float = 1.96):
    """Intervalo de Wilson para una proporción (k éxitos de n)."""
    k = np.asarray(k, dtype=float)
    n = np.asarray(n, dtype=float)
    p = k / n
    d = 1 + z ** 2 / n
    centro = (p + z ** 2 / (2 * n)) / d
    mitad = z * np.sqrt(p * (1 - p) / n + z ** 2 / (4 * n ** 2)) / d
    return centro - mitad, centro + mitad


def con_ic(df: pl.DataFrame, exitos: str, total: str, prefijo: str = "") -> pl.DataFrame:
    """Agrega tasa (%) e IC 95 % de Wilson (%) a una tabla de conteos."""
    inf, sup = wilson(df[exitos].to_numpy(), df[total].to_numpy())
    return df.with_columns(
        (pl.col(exitos) / pl.col(total) * 100).alias(f"{prefijo}tasa_pct"),
        pl.Series(f"{prefijo}ic95_inf_pct", inf * 100),
        pl.Series(f"{prefijo}ic95_sup_pct", sup * 100),
    )


def guardar(df: pl.DataFrame, nombre: str, titulo: str) -> None:
    TABLAS.mkdir(parents=True, exist_ok=True)
    df.write_csv(TABLAS / nombre)
    print(f"\n--- {titulo}  ->  reports/tablas/{nombre}")
    with pl.Config(tbl_rows=40, tbl_cols=20, fmt_str_lengths=50, float_precision=3):
        print(df)


def cargar_artefactos():
    """Modelo y segmentación guardados (None si no están disponibles)."""
    try:
        import prediccion as pr
        if (MODELOS / "modelo_conversion.joblib").exists():
            return pr, pr.cargar_artefactos(MODELOS)
    except Exception as error:  # noqa: BLE001
        print(f"  (sin modelo guardado: {error})")
    return None, None


def evaluar_modelo(sesiones: pl.DataFrame, pr, art):
    """ROC-AUC y PR-AUC del modelo guardado en las sesiones de prueba."""
    from sklearn.metrics import average_precision_score, roc_auc_score
    pob = sesiones.filter(pl.col("poblacion_modelo") & (pl.col("conjunto") == "prueba"))
    prob = pr.puntuar_sesiones(pob, art)["probabilidad_compra"].to_numpy()
    y = pob["compra"].to_numpy()
    resultado = {
        "sesiones_prueba": pob.height,
        "roc_auc": float(roc_auc_score(y, prob)),
        "pr_auc": float(average_precision_score(y, prob)),
    }
    return resultado, pob.select("user_session").with_columns(pl.Series("prob", prob))


def es_dup() -> pl.Expr:
    return pl.col("es_duplicado_exacto")


# ----------------------------------------------------------------------
# A. Conversión por categoría y marca con intervalos de confianza
# ----------------------------------------------------------------------

def seccion_a(base: pl.LazyFrame, sesiones: pl.DataFrame) -> None:
    print("\n" + "=" * 72)
    print("A. CONVERSIÓN POR CATEGORÍA Y MARCA (noviembre a enero)")
    print("=" * 72)
    es = pl.col("event_type")
    pob = sesiones.filter(
        pl.col("poblacion_modelo")
        & pl.col("conjunto").is_in(["entrenamiento", "validacion"])
    ).select("user_session", "compra")

    primer = (
        base.filter(es == "cart")
        .select("user_session", "event_time", "archivo_origen", "fila_origen",
                pl.col("category_id"),
                pl.col("brand").cast(pl.String).alias("brand"),
                pl.col("category_code").cast(pl.String).alias("category_code"))
        .join(pob.lazy(), on="user_session", how="inner")
        .sort(["user_session", "event_time", "archivo_origen", "fila_origen"])
        .group_by("user_session", maintain_order=True)
        .agg(pl.col("category_id").first(), pl.col("brand").first(),
             pl.col("category_code").first(), pl.col("compra").first())
        .collect(engine="streaming")
    )
    total, compras = primer.height, int(primer["compra"].sum())
    tasa_global = compras / total
    print(f"  Sesiones con carrito (nov-ene): {total:,}; conversión {tasa_global:.2%}")

    def tabla(columna: str, excluir=None) -> pl.DataFrame:
        agr = (primer.group_by(columna)
               .agg(pl.len().alias("sesiones"),
                    pl.col("compra").sum().cast(pl.Int64).alias("compras")))
        if excluir is not None:
            agr = agr.filter(~pl.col(columna).is_in(excluir) & pl.col(columna).is_not_null())
        agr = (agr.filter(pl.col("sesiones") >= MIN_SESIONES_GRUPO)
               .sort("sesiones", descending=True).head(TOP_GRUPOS))
        agr = con_ic(agr, "compras", "sesiones")
        return agr.with_columns(
            (pl.col("tasa_pct") - tasa_global * 100).alias("diferencia_pp"),
            pl.when(pl.col("ic95_inf_pct") > tasa_global * 100).then(pl.lit("mayor que el promedio"))
            .when(pl.col("ic95_sup_pct") < tasa_global * 100).then(pl.lit("menor que el promedio"))
            .otherwise(pl.lit("no distinguible del promedio")).alias("frente_al_promedio"),
        )

    # Etiqueta legible de cada categoría: el category_code más frecuente.
    etiquetas = (primer.filter(pl.col("category_code").is_not_null()
                               & (pl.col("category_code") != "unknown"))
                 .group_by("category_id", "category_code").agg(pl.len().alias("n"))
                 .sort(["category_id", "n"], descending=[False, True])
                 .group_by("category_id", maintain_order=True)
                 .agg(pl.col("category_code").first().alias("category_code_mas_frecuente")))
    cat = tabla("category_id").join(etiquetas, on="category_id", how="left").sort(
        "sesiones", descending=True)
    guardar(cat, "10_conversion_categoria.csv",
            f"Conversión por categoría del primer producto (las {TOP_GRUPOS} mayores)")

    marcas = tabla("brand", excluir=["unknown"])
    guardar(marcas, "10_conversion_marca.csv",
            f"Conversión por marca del primer producto (las {TOP_GRUPOS} mayores, sin «unknown»)")

    desconocida = primer.filter(pl.col("brand").is_null() | (pl.col("brand") == "unknown"))
    conocida = primer.filter(pl.col("brand").is_not_null() & (pl.col("brand") != "unknown"))
    resumen = pl.DataFrame({
        "grupo": ["Marca conocida", "Marca desconocida", "Todas"],
        "sesiones": [conocida.height, desconocida.height, total],
        "compras": [int(conocida["compra"].sum()), int(desconocida["compra"].sum()), compras],
    })
    guardar(con_ic(resumen, "compras", "sesiones"), "10_conversion_marca_conocida.csv",
            "Conversión con y sin marca conocida")

    # Concentración: cuántas categorías y marcas explican la mayor parte de los carritos.
    for columna, nombre in (("category_id", "categorías"), ("brand", "marcas")):
        conteo = (primer.filter(pl.col(columna).is_not_null() if columna == "brand"
                                else pl.lit(True))
                  .group_by(columna).agg(pl.len().alias("n")).sort("n", descending=True))
        acum = conteo["n"].cum_sum() / conteo["n"].sum()
        for corte in (0.5, 0.8):
            k = int((acum.to_numpy() < corte).sum() + 1)
            print(f"  {k} de {conteo.height} {nombre} concentran el {corte:.0%} de los carritos")


# ----------------------------------------------------------------------
# B. Abandono por sesión frente a abandono real del cliente
# ----------------------------------------------------------------------

def seccion_b(base: pl.LazyFrame, sesiones: pl.DataFrame) -> None:
    print("\n" + "=" * 72)
    print(f"B. ABANDONO POR SESIÓN Y ABANDONO REAL (seguimiento de {VENTANA_DIAS} días)")
    print("=" * 72)
    es = pl.col("event_type")
    ventana = pl.duration(days=VENTANA_DIAS)

    ultimo = base.select(pl.col("event_time").max()).collect().item()
    pob = (sesiones.filter(pl.col("poblacion_modelo"))
           .select("user_session", "user_id", "fin", "mes_inicio", "compra")
           .filter(pl.col("fin") + ventana <= ultimo))   # seguimiento completo
    print(f"  Sesiones con carrito y seguimiento completo: {pob.height:,}")

    compras = (base.filter((es == "purchase") & ~pl.col("sesion_nula"))
               .select("user_id", "product_id", pl.col("event_time").alias("t_compra"))
               .unique().collect(engine="streaming"))

    # (1) El usuario compra cualquier producto en otra sesión, dentro de la ventana.
    proxima = (compras.select("user_id", "t_compra").unique().sort("t_compra"))
    cualquiera = (pob.sort("fin")
                  .join_asof(proxima, left_on="fin", right_on="t_compra", by="user_id",
                             strategy="forward", allow_exact_matches=False)
                  .with_columns(
                      ((pl.col("t_compra") - pl.col("fin")) <= ventana)
                      .fill_null(False).alias("compra_otra_sesion_7d")))

    # (2) El usuario compra alguno de los productos que puso en este carrito.
    productos_carrito = (base.filter(es == "cart").select("user_session", "product_id").unique()
                         .join(pob.select("user_session", "user_id", "fin").lazy(),
                               on="user_session", how="inner")
                         .collect(engine="streaming"))
    mismo = (productos_carrito.join(compras, on=["user_id", "product_id"], how="inner")
             .filter((pl.col("t_compra") > pl.col("fin"))
                     & (pl.col("t_compra") <= pl.col("fin") + ventana))
             .select("user_session").unique()
             .with_columns(pl.lit(True).alias("compra_mismo_producto_7d")))

    datos = (cualquiera.join(mismo, on="user_session", how="left")
             .with_columns(pl.col("compra_mismo_producto_7d").fill_null(False)))

    def resumir(df: pl.DataFrame) -> pl.DataFrame:
        return df.select(
            pl.len().alias("sesiones_con_carrito"),
            (pl.col("compra") == 1).sum().alias("compran_en_la_sesion"),
            (pl.col("compra") == 0).sum().alias("abandonan_la_sesion"),
            ((pl.col("compra") == 0) & pl.col("compra_otra_sesion_7d")).sum()
            .alias("abandonadas_pero_cliente_compra_otro_producto_7d"),
            ((pl.col("compra") == 0) & pl.col("compra_mismo_producto_7d")).sum()
            .alias("abandonadas_pero_cliente_compra_mismo_producto_7d"),
        ).with_columns(
            (pl.col("abandonan_la_sesion") / pl.col("sesiones_con_carrito") * 100)
            .alias("abandono_sesion_pct"),
            ((pl.col("abandonan_la_sesion") - pl.col("abandonadas_pero_cliente_compra_otro_producto_7d"))
             / pl.col("sesiones_con_carrito") * 100)
            .alias("abandono_cliente_cualquier_compra_pct"),
            ((pl.col("abandonan_la_sesion") - pl.col("abandonadas_pero_cliente_compra_mismo_producto_7d"))
             / pl.col("sesiones_con_carrito") * 100)
            .alias("abandono_cliente_mismo_producto_pct"),
            (pl.col("abandonadas_pero_cliente_compra_mismo_producto_7d")
             / pl.col("abandonan_la_sesion") * 100)
            .alias("pct_abandonadas_recuperadas_mismo_producto"),
        )

    por_mes = (datos.group_by("mes_inicio", maintain_order=False)
               .map_groups(lambda g: resumir(g).with_columns(
                   pl.lit(g["mes_inicio"][0]).alias("mes_inicio")))
               .sort("mes_inicio"))
    total = resumir(datos).with_columns(pl.lit("Total").alias("mes_inicio"))
    tabla = pl.concat([por_mes, total.select(por_mes.columns)])
    guardar(tabla.select("mes_inicio", pl.exclude("mes_inicio")),
            "10_abandono_sesion_vs_cliente.csv",
            "Abandono por sesión frente a abandono real del cliente")

    # Cuántos clientes con carritos sin compra compran después en el periodo.
    usuarios_abandono = (sesiones.filter(pl.col("poblacion_modelo") & (pl.col("compra") == 0))
                         .select("user_id").unique())
    compradores = compras.select("user_id").unique()
    print(f"  Usuarios con al menos un carrito abandonado: {usuarios_abandono.height:,}; "
          f"de ellos, {usuarios_abandono.join(compradores, on='user_id').height:,} "
          "compran algo en algún momento del periodo")


# ----------------------------------------------------------------------
# C. Colas largas y posible actividad automatizada
# ----------------------------------------------------------------------

def seccion_c(base: pl.LazyFrame, sesiones: pl.DataFrame, usuarios: pl.DataFrame) -> None:
    print("\n" + "=" * 72)
    print("C. COLAS LARGAS Y POSIBLE ACTIVIDAD AUTOMATIZADA")
    print("=" * 72)
    cuantiles = [0.5, 0.9, 0.99, 0.999, 0.9999]

    def percentiles(serie: pl.Series, nombre: str) -> dict:
        fila = {"variable": nombre}
        for q in cuantiles:
            fila[f"p{q * 100:g}"] = float(serie.quantile(q, "linear"))
        fila["maximo"] = float(serie.max())
        return fila

    eventos_usuario = (usuarios["total_visualizaciones"] + usuarios["total_carritos"]
                       + usuarios["total_retiros"] + usuarios["total_compras"])
    filas = [
        percentiles(sesiones["eventos"], "eventos por sesión"),
        percentiles(sesiones["total_compras"], "compras por sesión"),
        percentiles(sesiones["duracion_seg"], "duración de la sesión (s)"),
        percentiles(eventos_usuario, "eventos por usuario"),
        percentiles(usuarios["total_sesiones"].cast(pl.Float64), "sesiones por usuario"),
    ]
    guardar(pl.DataFrame(filas), "10_colas_percentiles.csv",
            "Percentiles de las distribuciones de cola larga")

    # Concentración: parte de los eventos que aportan las sesiones y usuarios más activos.
    conc = []
    for nombre, serie in (("sesiones", sesiones["eventos"]), ("usuarios", eventos_usuario)):
        ordenada = serie.sort(descending=True)
        total = float(ordenada.sum())
        for fraccion in (0.001, 0.01):
            k = max(1, int(round(len(ordenada) * fraccion)))
            conc.append({"unidad": nombre, "top_fraccion": f"{fraccion:.1%}",
                         "unidades": k, "pct_de_los_eventos": float(ordenada[:k].sum()) / total * 100})
    guardar(pl.DataFrame(conc), "10_colas_concentracion.csv",
            "Parte de los eventos que aportan las sesiones y usuarios más activos")

    # Criterios de actividad sospechosa. Son heurísticas: la fuente no trae
    # IP, agente de usuario ni otra señal que permita confirmar un bot.
    p999 = float(sesiones["eventos"].quantile(0.999, "linear"))
    s = sesiones.with_columns(
        pl.col("sesion_compra_masiva").alias("c_compra_masiva"),
        ((pl.col("eventos") >= 100)
         & (pl.col("eventos") / pl.col("duracion_seg").clip(lower_bound=1) >= 1.0))
        .alias("c_ritmo_de_1_evento_por_segundo"),
        (pl.col("eventos") > p999).alias("c_eventos_sobre_p99_9"),
    ).with_columns(
        (pl.col("c_compra_masiva") | pl.col("c_ritmo_de_1_evento_por_segundo")
         | pl.col("c_eventos_sobre_p99_9")).alias("c_cualquiera"))
    criterios = [c for c in s.columns if c.startswith("c_")]
    t_ev, t_co, t_se = s["eventos"].sum(), s["total_compras"].sum(), s.height
    filas = []
    for c in criterios:
        sub = s.filter(pl.col(c))
        filas.append({"criterio": c[2:], "sesiones": sub.height,
                      "pct_sesiones": sub.height / t_se * 100,
                      "eventos": int(sub["eventos"].sum()),
                      "pct_eventos": float(sub["eventos"].sum()) / float(t_ev) * 100,
                      "compras": int(sub["total_compras"].sum()),
                      "pct_compras": float(sub["total_compras"].sum()) / float(t_co) * 100})
    guardar(pl.DataFrame(filas), "10_actividad_sospechosa.csv",
            f"Sesiones con señales de actividad automatizada (umbral p99,9 = {p999:.0f} eventos)")

    # Efecto sobre los resultados: conversión del modelo con y sin esas sesiones.
    pob = s.filter(pl.col("poblacion_modelo"))
    comparacion = pl.DataFrame({
        "población": ["Población del modelo", "Sin sesiones sospechosas"],
        "sesiones": [pob.height, pob.filter(~pl.col("c_cualquiera")).height],
        "compras": [int(pob["compra"].sum()),
                    int(pob.filter(~pl.col("c_cualquiera"))["compra"].sum())],
    })
    guardar(con_ic(comparacion, "compras", "sesiones"), "10_efecto_sospechosas_conversion.csv",
            "Conversión con y sin sesiones sospechosas")

    pr, art = cargar_artefactos()
    if art is not None:
        todos, _ = evaluar_modelo(sesiones, pr, art)
        limpias, _ = evaluar_modelo(s.filter(~pl.col("c_cualquiera")).select(sesiones.columns),
                                    pr, art)
        guardar(pl.DataFrame([{"población": "Todas", **todos},
                              {"población": "Sin sesiones sospechosas", **limpias}]),
                "10_efecto_sospechosas_modelo.csv",
                "Modelo guardado en febrero con y sin sesiones sospechosas")

    # Usuarios: cuántos de la segmentación tienen sesiones sospechosas.
    sospechosos = s.filter(pl.col("c_cualquiera")).select("user_id").unique()
    seg = usuarios.filter(pl.col("poblacion_segmentacion"))
    marca = seg.join(sospechosos.with_columns(pl.lit(True).alias("sospechoso")),
                     on="user_id", how="left").with_columns(pl.col("sospechoso").fill_null(False))
    print(f"\n  Compradores de la segmentación con alguna sesión sospechosa: "
          f"{int(marca['sospechoso'].sum()):,} de {marca.height:,} "
          f"({marca['sospechoso'].mean():.2%}); aportan "
          f"{marca.filter(pl.col('sospechoso'))['monto_total'].sum() / marca['monto_total'].sum():.2%} del monto")


# ----------------------------------------------------------------------
# D. Sensibilidad frente a la eliminación de duplicados exactos
# ----------------------------------------------------------------------

def base_escenario(eventos: pl.LazyFrame, productos: pl.LazyFrame, escenario: str) -> pl.LazyFrame:
    base = ta.eventos_con_precio(eventos, productos)
    if escenario == "sin_duplicados":              # lo que se usó en el informe
        return base.filter(~es_dup())
    if escenario == "sin_duplicados_salvo_compras":  # compras repetidas = más unidades
        return base.filter(~es_dup() | (pl.col("event_type") == "purchase"))
    return base                                    # con_duplicados


def seccion_d(eventos: pl.LazyFrame, productos: pl.DataFrame, sesiones_ref: pl.DataFrame) -> None:
    print("\n" + "=" * 72)
    print("D. SENSIBILIDAD FRENTE A LA ELIMINACIÓN DE DUPLICADOS EXACTOS")
    print("=" * 72)
    es = pl.col("event_type")

    # D1. Qué son los duplicados: tipo de evento y número de repeticiones.
    por_tipo = (eventos.group_by("event_type")
                .agg(pl.len().alias("eventos"), es_dup().sum().alias("duplicados"))
                .collect(engine="streaming")
                .with_columns((pl.col("duplicados") / pl.col("eventos") * 100).alias("pct_duplicados"),
                              (pl.col("duplicados") / pl.col("duplicados").sum() * 100)
                              .alias("pct_de_todos_los_duplicados"))
                .sort("duplicados", descending=True))
    guardar(por_tipo, "10_duplicados_por_tipo.csv", "Duplicados exactos por tipo de evento")
    if "repeticiones_exactas" in eventos.collect_schema().names():
        reps = (eventos.filter(es_dup())
                .group_by("repeticiones_exactas").agg(pl.len().alias("filas_duplicadas"))
                .sort("repeticiones_exactas").collect(engine="streaming"))
        guardar(reps, "10_duplicados_repeticiones.csv",
                "Duplicados según el número de veces que aparece la misma fila")

    pr, art = cargar_artefactos()
    resultados, probs, segs, usuarios_por_esc = [], {}, {}, {}
    for esc in ("sin_duplicados", "con_duplicados", "sin_duplicados_salvo_compras"):
        t0 = time.perf_counter()
        print(f"\n  Escenario «{esc}»")
        base = base_escenario(eventos, productos.lazy(), esc)
        if esc == "sin_duplicados":
            ses = sesiones_ref
        else:
            ses = ta.construir_sesiones(base)
        usu = ta.construir_usuarios(base, ses)
        ind = base.select(
            pl.len().alias("eventos"),
            ((es == "remove_from_cart").sum() / (es == "cart").sum() * 100).alias("retiros_por_100_carritos"),
            (es == "purchase").sum().alias("eventos_de_compra"),
            pl.col("precio_analisis").filter(es == "purchase").sum().alias("monto_total_compras"),
        ).collect(engine="streaming").row(0, named=True)
        pob = ses.filter(pl.col("poblacion_modelo"))
        fila = {"escenario": esc, **ind,
                "sesiones_poblacion_modelo": pob.height,
                "conversion_pct": float(pob["compra"].mean() * 100),
                "vistas_antes_carrito_media": float(pob["vistas_antes_carrito"].mean()),
                "tasa_retiro_usuario_mediana": float(
                    usu.filter(pl.col("poblacion_segmentacion"))["tasa_retiro"].median())}
        if art is not None:
            metricas, prob = evaluar_modelo(ses, pr, art)
            fila.update({"roc_auc_prueba": metricas["roc_auc"], "pr_auc_prueba": metricas["pr_auc"]})
            probs[esc] = prob
            seg_u = usu.filter(pl.col("poblacion_segmentacion"))
            segs[esc] = seg_u.select("user_id").with_columns(
                pl.Series("segmento_id", pr.asignar_segmentos(seg_u, art)["segmento_id"].to_numpy()))
        resultados.append(fila)
        print(f"    listo en {time.perf_counter() - t0:.0f} s")
    guardar(pl.DataFrame(resultados), "10_sensibilidad_duplicados.csv",
            "Indicadores por escenario de tratamiento de duplicados")

    if art is not None and "sin_duplicados" in probs:
        from sklearn.metrics import adjusted_rand_score
        filas = []
        for esc in ("con_duplicados", "sin_duplicados_salvo_compras"):
            union = probs["sin_duplicados"].join(probs[esc], on="user_session", suffix="_alt")
            corr = float(np.corrcoef(union["prob"], union["prob_alt"])[0, 1])
            k = int(len(union) * 0.2)
            top_a = set(union.sort("prob", descending=True)["user_session"][:k].to_list())
            top_b = set(union.sort("prob_alt", descending=True)["user_session"][:k].to_list())
            seg = segs["sin_duplicados"].join(segs[esc], on="user_id", suffix="_alt")
            filas.append({
                "escenario_frente_a_sin_duplicados": esc,
                "correlacion_probabilidades": corr,
                "coincidencia_20pct_superior": len(top_a & top_b) / k,
                "compradores_comparados": seg.height,
                "ari_segmentos": float(adjusted_rand_score(seg["segmento_id"], seg["segmento_id_alt"])),
                "pct_compradores_que_cambian_de_segmento":
                    float((seg["segmento_id"] != seg["segmento_id_alt"]).mean() * 100),
            })
        guardar(pl.DataFrame(filas), "10_sensibilidad_duplicados_modelo_segmentos.csv",
                "Estabilidad del modelo y de los segmentos guardados frente al tratamiento de duplicados")


# ----------------------------------------------------------------------
# E. Imputación de precios 0 sin información futura
# ----------------------------------------------------------------------

def base_precio_causal(eventos: pl.LazyFrame, productos: pl.LazyFrame) -> pl.LazyFrame:
    """precio_analisis con la mediana de los meses ANTERIORES al del evento.

    Octubre de 2019 (primer mes, sin meses anteriores) usa la mediana de
    octubre; esas sesiones solo calientan el historial y no se usan para
    entrenar, validar ni probar.
    """
    base = ta.eventos_con_precio(eventos, productos).filter(~es_dup())
    mes = pl.col("event_time").dt.strftime("%Y-%m")
    positivos = base.filter(pl.col("price") > 0).with_columns(mes.alias("_mes"))
    meses = sorted(positivos.select("_mes").unique().collect()["_mes"].to_list())
    partes = []
    for i, m in enumerate(meses):
        ref = positivos.filter(pl.col("_mes") == m) if i == 0 else positivos.filter(pl.col("_mes") < m)
        partes.append(ref.group_by("product_id").agg(pl.col("price").median().alias("_mediana_previa"))
                      .with_columns(pl.lit(m).alias("_mes")))
    medianas = pl.concat(partes)
    return (base.with_columns(mes.alias("_mes"))
            .join(medianas, on=["product_id", "_mes"], how="left")
            .with_columns(
                pl.when(pl.col("price") > 0).then(pl.col("price"))
                .when(pl.col("price") == 0).then(pl.col("_mediana_previa"))
                .otherwise(None).alias("precio_analisis_causal"))
            .drop("_mediana_previa"))


def seccion_e(eventos: pl.LazyFrame, productos: pl.DataFrame, sesiones_ref: pl.DataFrame) -> None:
    print("\n" + "=" * 72)
    print("E. IMPUTACIÓN DE PRECIOS 0: MEDIANA DE TODO EL PERIODO FRENTE A MESES ANTERIORES")
    print("=" * 72)
    base = base_precio_causal(eventos, productos.lazy())

    ceros = base.filter(pl.col("price") == 0)
    por_mes = (ceros.group_by("_mes")
               .agg(pl.len().alias("eventos_precio_0"),
                    pl.col("precio_analisis").is_not_null().sum().alias("imputados_mediana_periodo"),
                    pl.col("precio_analisis_causal").is_not_null().sum().alias("imputados_meses_previos"),
                    ((pl.col("precio_analisis") - pl.col("precio_analisis_causal")).abs()
                     / pl.col("precio_analisis_causal")).median().alias("dif_relativa_mediana"),
                    (((pl.col("precio_analisis") - pl.col("precio_analisis_causal")).abs()
                      / pl.col("precio_analisis_causal")) > 0.05).sum().alias("difieren_mas_de_5pct"))
               .sort("_mes").collect(engine="streaming").rename({"_mes": "mes"}))
    guardar(por_mes, "10_imputacion_precio_por_mes.csv",
            "Eventos con precio 0 y su imputación según la mediana usada")

    pr, art = cargar_artefactos()
    # Sesiones reconstruidas con el precio causal (se sustituye la columna).
    base_c = base.with_columns(pl.col("precio_analisis_causal").alias("precio_analisis")) \
                 .drop("precio_analisis_causal", "_mes")
    ses_c = ta.construir_sesiones(base_c)
    pob_r = sesiones_ref.filter(pl.col("poblacion_modelo"))
    pob_c = ses_c.filter(pl.col("poblacion_modelo"))
    cmp_ = (pob_r.select("user_session", pl.col("precio_primer_carrito").alias("p_periodo"))
            .join(pob_c.select("user_session", pl.col("precio_primer_carrito").alias("p_previo")),
                  on="user_session", how="inner"))
    cambian = cmp_.filter((pl.col("p_periodo") != pl.col("p_previo"))
                          | (pl.col("p_periodo").is_null() != pl.col("p_previo").is_null()))
    filas = [{"indicador": "sesiones de la población del modelo", "valor": pob_r.height},
             {"indicador": "sesiones cuyo precio del primer carrito cambia", "valor": cambian.height},
             {"indicador": "% de sesiones afectadas", "valor": cambian.height / pob_r.height * 100},
             {"indicador": "sesiones sin precio del primer carrito (mediana del periodo)",
              "valor": int(pob_r["precio_primer_carrito"].is_null().sum())},
             {"indicador": "sesiones sin precio del primer carrito (meses previos)",
              "valor": int(pob_c["precio_primer_carrito"].is_null().sum())}]
    if art is not None:
        m_r, _ = evaluar_modelo(sesiones_ref, pr, art)
        m_c, _ = evaluar_modelo(ses_c, pr, art)
        filas += [{"indicador": "ROC-AUC en prueba (mediana del periodo)", "valor": m_r["roc_auc"]},
                  {"indicador": "ROC-AUC en prueba (meses previos)", "valor": m_c["roc_auc"]},
                  {"indicador": "PR-AUC en prueba (mediana del periodo)", "valor": m_r["pr_auc"]},
                  {"indicador": "PR-AUC en prueba (meses previos)", "valor": m_c["pr_auc"]}]
    guardar(pl.DataFrame(filas, schema={"indicador": pl.String, "valor": pl.Float64}),
            "10_imputacion_precio_efecto_modelo.csv",
            "Efecto de la imputación sin información futura sobre el precio del primer carrito y el modelo")


# ----------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Respuesta a las observaciones del docente")
    parser.add_argument("--fuente", choices=FUENTES, default="completo")
    parser.add_argument("--secciones", nargs="+", choices=list("ABCDE"), default=list("ABCDE"))
    args = parser.parse_args()

    carpeta = carpeta_procesado(args.fuente)
    inicio = time.perf_counter()
    print("=" * 72)
    print(f"10 - RESPUESTA A LAS OBSERVACIONES DEL DOCENTE ({args.fuente})")
    print("=" * 72)

    eventos = pl.scan_parquet(carpeta / "eventos.parquet")
    productos = pl.read_parquet(carpeta / "productos.parquet")
    sesiones = pl.read_parquet(carpeta / "sesiones.parquet")
    usuarios = pl.read_parquet(carpeta / "usuarios.parquet")
    base = ta.eventos_con_precio(eventos, productos.lazy()).filter(~es_dup())

    if "A" in args.secciones:
        seccion_a(base, sesiones)
    if "B" in args.secciones:
        seccion_b(base, sesiones)
    if "C" in args.secciones:
        seccion_c(base, sesiones, usuarios)
    if "D" in args.secciones:
        seccion_d(eventos, productos, sesiones)
    if "E" in args.secciones:
        seccion_e(eventos, productos, sesiones)

    print(f"\nDuración: {time.perf_counter() - inicio:.1f} s")
    print(f"Tablas en: {relativa(TABLAS)} (archivos 10_*.csv)")


if __name__ == "__main__":
    main()
