"""
Prototipo de despliegue (fase 4): probabilidad de compra y segmentos de clientes.

Uso, desde la raíz del repositorio:

    python -m pip install -r requirements.txt
    streamlit run app/app_conversion.py

Requiere haber ejecutado antes notebooks/03_modelado_evaluacion.ipynb, que
guarda los modelos en la carpeta modelos/. El prototipo no usa datos
personales: solo variables agregadas de la sesión y del cliente.
"""

import sys
from pathlib import Path

import pandas as pd
import polars as pl
import streamlit as st

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))
import prediccion as pr  # noqa: E402

st.set_page_config(page_title="Conversión y segmentos · tienda de cosméticos", layout="wide")

ACCIONES = {
    "Alta": "Priorizar: recordatorio del carrito en las primeras horas y ayuda en el pago.",
    "Media": "Recordatorio estándar del carrito, sin descuento.",
    "Baja": "No intervenir de forma individual; incluir solo en comunicaciones generales.",
}
ACCIONES_SEGMENTO = {
    "Frecuentes de alto valor": "Programa de fidelización y acceso anticipado; evitar descuentos innecesarios.",
    "Recientes de una compra": "Incentivar la segunda compra en las semanas siguientes (recomendaciones, envío gratis).",
    "Exploradores indecisos": "Recordatorios de carrito y de productos vistos; revisar fricción en el pago.",
    "Ocasionales inactivos": "Campaña de reactivación de bajo costo; medir respuesta antes de invertir más.",
}
DIAS = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]


def pct(x: float, d: int = 1) -> str:
    return f"{x * 100:.{d}f} %".replace(".", ",")


@st.cache_resource
def artefactos() -> dict:
    return pr.cargar_artefactos(RAIZ / "modelos")


try:
    art = artefactos()
except FileNotFoundError:
    st.error("No se encontraron los modelos. Ejecute primero notebooks/03_modelado_evaluacion.ipynb.")
    st.stop()

meta = art["metadatos"]
mc = meta["clasificacion"]

st.title("Conversión del carrito y segmentos de clientes")
st.caption(f"Prototipo académico · modelo {mc['modelo']} entrenado con {mc['entrenamiento']} · "
           f"artefactos creados el {meta['creado'][:10]}")

c1, c2, c3, c4 = st.columns(4)
c1.metric("ROC-AUC en prueba (feb. 2020)", f"{mc['metricas_prueba']['roc_auc']:.3f}".replace(".", ","))
c2.metric("PR-AUC en prueba", f"{mc['metricas_prueba']['pr_auc']:.3f}".replace(".", ","),
          help=f"Azar: {mc['tasa_compra_prueba']:.3f}".replace(".", ","))
c3.metric("Recall con el umbral", pct(mc["metricas_prueba"]["recall"]))
c4.metric("Precisión con el umbral", pct(mc["metricas_prueba"]["precision"]))

tab1, tab2, tab3 = st.tabs(["Puntuar una sesión", "Puntuar un archivo de sesiones", "Segmento de un cliente"])

with tab1:
    st.write("Datos disponibles en el momento del **primer carrito** de la sesión.")
    with st.form("sesion"):
        a, b, c = st.columns(3)
        sesiones_previas = a.number_input("Sesiones previas del usuario", 0, 100_000, 3)
        compras_previas = a.number_input("Sesiones previas con compra", 0, 10_000, 1)
        dias_previa = a.number_input("Días desde la sesión previa", 0.0, 400.0, 5.0,
                                     help="Se ignora si el usuario no tiene sesiones previas.")
        vistas = b.number_input("Vistas antes del primer carrito", 0, 10_000, 2)
        productos_vistos = b.number_input("Productos distintos vistos antes", 0, 10_000, 2)
        precio_vistas = b.number_input("Precio medio de lo visto antes", 0.0, 1_000.0, 6.0)
        precio_carrito = c.number_input("Precio del primer producto agregado", 0.0, 1_000.0, 8.0)
        segundos = c.number_input("Segundos hasta el primer carrito", 0, 10_000_000, 90)
        hora = c.slider("Hora del primer carrito (UTC)", 0, 23, 10)
        d1, d2, d3 = st.columns(3)
        dia = d1.selectbox("Día de la semana", DIAS, index=2)
        categoria = d2.selectbox("Categoría del producto (category_id)",
                                 mc["categorias_frecuentes"] + ["Otra"])
        marca_desconocida = d3.checkbox("Producto sin marca conocida")
        enviar = st.form_submit_button("Calcular probabilidad")
    if enviar:
        sesion = pl.DataFrame({
            "vistas_antes_carrito": [vistas],
            "productos_vistos_antes_carrito": [min(productos_vistos, vistas)],
            "precio_medio_vistas_antes_carrito": [precio_vistas if vistas > 0 else None],
            "precio_primer_carrito": [precio_carrito],
            "seg_hasta_primer_carrito": [segundos],
            "hora_primer_carrito": [hora],
            "dia_semana_primer_carrito": [DIAS.index(dia) + 1],
            "marca_desconocida_primer_carrito": [marca_desconocida],
            "categoria_primer_carrito": ["-1" if categoria == "Otra" else categoria],
            "sesiones_previas_usuario": [sesiones_previas],
            "compras_previas_usuario": [min(compras_previas, sesiones_previas)],
            "dias_desde_sesion_previa": [dias_previa if sesiones_previas > 0 else None],
        }, schema_overrides={"precio_medio_vistas_antes_carrito": pl.Float64,
                             "dias_desde_sesion_previa": pl.Float64})
        r = pr.puntuar_sesiones(sesion, art).iloc[0]
        base = mc["tasa_compra_prueba"]
        x, y_ = st.columns([1, 2])
        x.metric("Probabilidad de compra", pct(r["probabilidad_compra"]),
                 delta=f"{(r['probabilidad_compra'] / base - 1) * 100:+.0f} % frente al promedio".replace(".", ","))
        y_.markdown(f"**Prioridad: {r['prioridad']}**  \n{ACCIONES[r['prioridad']]}")
        st.caption("La probabilidad es orientativa: el modelo separa grupos de sesiones, no anticipa con "
                   "certeza la decisión de una persona.")

with tab2:
    st.write("Suba un archivo Parquet o CSV con las columnas de la tabla de sesiones "
             f"({', '.join(pr.COLUMNAS_ENTRADA)}). Solo se puntúan las sesiones con carrito.")
    archivo = st.file_uploader("Archivo de sesiones", type=["parquet", "csv"])
    if archivo is not None:
        datos = pl.read_parquet(archivo) if archivo.name.endswith(".parquet") else pl.read_csv(archivo)
        if "tiene_carrito" in datos.columns:
            datos = datos.filter(pl.col("tiene_carrito"))
        try:
            puntuadas = pr.puntuar_sesiones(datos, art)
        except ValueError as e:
            st.error(str(e))
            st.stop()
        ident = [c for c in ("user_session", "inicio") if c in datos.columns]
        salida = pd.concat([datos.select(ident).to_pandas(), puntuadas], axis=1) if ident else puntuadas
        resumen = salida["prioridad"].value_counts().reindex(["Alta", "Media", "Baja"]).fillna(0).astype(int)
        st.write(f"Sesiones puntuadas: {len(salida):,}".replace(",", "."))
        st.bar_chart(resumen)
        st.dataframe(salida.sort_values("probabilidad_compra", ascending=False).head(200))
        st.download_button("Descargar puntuaciones (CSV)", salida.to_csv(index=False).encode("utf-8"),
                           "sesiones_puntuadas.csv", "text/csv")

with tab3:
    st.write("Variables del cliente en los últimos meses (las mismas de la segmentación).")
    with st.form("cliente"):
        a, b = st.columns(2)
        recencia = a.number_input("Días desde la última compra", 0.0, 1_000.0, 20.0)
        frecuencia = a.number_input("Sesiones con compra", 1, 1_000, 2)
        monto = a.number_input("Monto total comprado", 0.0, 100_000.0, 60.0)
        sesiones = b.number_input("Sesiones totales", 1, 100_000, 10)
        retiro = b.number_input("Retiros del carrito por cada adición", 0.0, 100.0, 0.3)
        enviar_c = st.form_submit_button("Asignar segmento")
    if enviar_c:
        cliente = pd.DataFrame({"recencia_dias": [recencia], "sesiones_con_compra": [frecuencia],
                                "monto_total": [monto], "total_sesiones": [max(sesiones, frecuencia)],
                                "tasa_retiro": [retiro]})
        seg = pr.asignar_segmentos(cliente, art).iloc[0]["segmento"]
        st.markdown(f"**Segmento: {seg}**  \n{ACCIONES_SEGMENTO[seg]}")
    perfil = RAIZ / "reports" / "tablas" / "08_perfil_segmentos.csv"
    if perfil.exists():
        st.write("Perfil de los segmentos (compradores de octubre de 2019 a febrero de 2020):")
        p = pd.read_csv(perfil)[["segmento", "compradores", "pct_compradores", "pct_monto",
                                 "recencia_mediana_dias", "sesiones_con_compra_mediana", "monto_mediano"]]
        st.dataframe(p.round(1), hide_index=True)
