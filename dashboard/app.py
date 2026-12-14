"""Dashboard de Olist sobre las vistas del almacén (src/olist_etl/sql/views.sql).

    streamlit run dashboard/app.py

Las métricas se definen en las vistas; aquí solo se filtra, se suma y se dibuja.
"""

from __future__ import annotations

import altair as alt
import polars as pl
import psycopg
import streamlit as st

from olist_etl.config import get_settings

AZUL, NARANJA = "#257de0", "#f47230"
AZULES = ["#eef5fe", "#9dc8f7", "#338ced", "#1757ac", "#0e3d7e"]
TEXTO = "#191919"
# Fuera de este rango el dataset solo trae unos pocos pedidos por mes.
MESES_COMPLETOS = ("2017-01", "2018-08")

QUERIES = {
    "ventas": "SELECT to_char(month, 'YYYY-MM') AS mes, state AS estado, region, orders AS pedidos,"
    " gmv::float8 AS ventas, freight::float8 AS flete FROM v_sales",
    "categorias": "SELECT to_char(month, 'YYYY-MM') AS mes, region, category AS categoria,"
    " gmv::float8 AS ventas FROM v_category_sales",
    "entregas": "SELECT to_char(month, 'YYYY-MM') AS mes, state AS estado, region,"
    " is_late AS tarde, review_score AS nota, orders AS pedidos,"
    " delivery_days_total::float8 AS dias FROM v_deliveries",
    "cohortes": "SELECT to_char(cohort, 'YYYY-MM') AS cohorte,"
    " to_char(activity_month, 'YYYY-MM') AS mes, month_number AS meses, cohort_size AS personas,"
    " customers AS volvieron, retention_pct::float8 AS retencion FROM v_cohorts",
    "rfm": "SELECT segment AS segmento, count(*) AS clientes, sum(monetary)::float8 AS ventas,"
    " count(*) FILTER (WHERE frequency >= 2) AS recurrentes FROM v_rfm GROUP BY segment",
}


@st.cache_data(ttl=600, show_spinner="Consultando el almacén…")
def consulta(nombre: str) -> pl.DataFrame:
    with psycopg.connect(get_settings().pg_dsn, connect_timeout=5) as conn:
        conn.execute("SET search_path TO olist_dw")
        return pl.read_database(QUERIES[nombre], conn, infer_schema_length=None)


# -------------------------------------------------------------------------------- formato


def numero(x: float, decimales: int = 0) -> str:
    """1234567.8 -> 1.234.567,8"""
    return f"{x:,.{decimales}f}".translate(str.maketrans(",.", ".,"))


def reales(x: float) -> str:
    return f"R$ {numero(x / 1e6, 2)} M" if abs(x) >= 1e6 else f"R$ {numero(x, 2)}"


def reales_corto(x: float) -> str:
    return f"R$ {numero(x / 1e3)} mil" if 1e4 <= abs(x) < 1e6 else reales(x)


def razon(a: float, b: float) -> float:
    return a / b if b else 0.0


# ------------------------------------------------------------------------------- gráficos

EJE_DECIMAL = "replace(datum.label, '.', ',')"


def linea(df: pl.DataFrame, valor: str, etiqueta: str, unidad: str) -> alt.LayerChart:
    """Serie mensual con una guía vertical que muestra el valor del mes más cercano."""
    cerca = alt.selection_point(
        nearest=True, on="pointerover", clear="pointerout", fields=["mes"], empty=False
    )
    base = alt.Chart(df).encode(
        # Mes como texto: como fecha, la zona horaria del navegador lo correría al mes anterior.
        x=alt.X("mes:O", title=None, axis=alt.Axis(labelAngle=0, labelOverlap=True))
    )
    visible = alt.when(cerca).then(alt.value(1)).otherwise(alt.value(0))
    y = alt.Y(f"{valor}:Q", title=unidad, axis=alt.Axis(labelExpr=EJE_DECIMAL, tickCount=5))
    return alt.layer(
        base.mark_line(color=AZUL, strokeWidth=2).encode(y=y),
        base.mark_rule(color="#999999").encode(
            opacity=visible,
            tooltip=[alt.Tooltip("mes:O", title="Mes"), alt.Tooltip("texto:N", title=etiqueta)],
        ),
        base.mark_point(color=AZUL, size=70, filled=True).encode(y=y, opacity=visible),
        base.mark_rule(strokeWidth=30, opacity=0)
        .encode(tooltip=[alt.Tooltip("mes:O", title="Mes"), alt.Tooltip("texto:N", title=etiqueta)])
        .add_params(cerca),
    ).properties(height=280)


def barras(df: pl.DataFrame, nombre: str, valor: str, etiqueta: str) -> alt.LayerChart:
    """Barras horizontales de mayor a menor, con el valor al final de cada una."""
    base = alt.Chart(df).encode(
        y=alt.Y(f"{nombre}:N", sort="-x", title=None, axis=alt.Axis(labelLimit=220, ticks=False)),
        # El 15 % extra deja sitio para la etiqueta de la barra más larga.
        x=alt.X(
            f"{valor}:Q",
            axis=None,
            scale=alt.Scale(domain=[0, (df[valor].max() or 1) * 1.15]),
        ),
        tooltip=[
            alt.Tooltip(f"{nombre}:N", title=nombre.capitalize()),
            alt.Tooltip("texto:N", title=etiqueta),
        ],
    )
    return alt.layer(
        base.mark_bar(color=AZUL, height=18, cornerRadiusEnd=4),
        base.mark_text(align="left", dx=6, color=TEXTO).encode(text="texto:N"),
    ).properties(height=max(df.height, 1) * 30 + 10)


def notas(df: pl.DataFrame) -> alt.LayerChart:
    """Reparto de calificaciones de los pedidos a tiempo y tarde."""
    grupos = ["A tiempo", "Tarde"]
    base = alt.Chart(df).encode(
        x=alt.X("nota:O", title="Estrellas", axis=alt.Axis(labelAngle=0)),
        xOffset=alt.XOffset("entrega:N", sort=grupos),
        y=alt.Y("porcentaje:Q", axis=None),
        tooltip=[
            alt.Tooltip("entrega:N", title="Entrega"),
            alt.Tooltip("nota:O", title="Estrellas"),
            alt.Tooltip("texto:N", title="Pedidos con esa nota"),
        ],
    )
    color = alt.Color(
        "entrega:N",
        sort=grupos,
        scale=alt.Scale(domain=grupos, range=[AZUL, NARANJA]),
        legend=alt.Legend(title=None, orient="top"),
    )
    return alt.layer(
        base.mark_bar(cornerRadiusEnd=4, stroke="white", strokeWidth=2).encode(color=color),
        base.mark_text(dy=-8, color=TEXTO).encode(text="texto:N"),
    ).properties(height=300)


def mapa_cohortes(df: pl.DataFrame) -> alt.Chart:
    return (
        alt.Chart(df)
        .mark_rect(stroke="white", strokeWidth=2)
        .encode(
            x=alt.X("meses:O", title="Meses desde la primera compra", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("cohorte:O", title="Mes de la primera compra"),
            color=alt.Color(
                "retencion:Q",
                scale=alt.Scale(range=AZULES, domainMin=0),
                legend=alt.Legend(title="% que volvió", labelExpr=EJE_DECIMAL),
            ),
            tooltip=[
                alt.Tooltip("cohorte:O", title="Primera compra"),
                alt.Tooltip("meses:O", title="Meses después"),
                alt.Tooltip("personas:Q", title="Personas en el grupo"),
                alt.Tooltip("volvieron:Q", title="Volvieron a comprar"),
                alt.Tooltip("texto:N", title="Porcentaje"),
            ],
        )
        .properties(height=520)
    )


def con_texto(df: pl.DataFrame, columna: str, formato) -> pl.DataFrame:
    return df.with_columns(pl.Series("texto", [formato(v) for v in df[columna]], dtype=pl.String))


def pct(x: float) -> str:
    return f"{numero(x, 1)} %"


# --------------------------------------------------------------------------------- vistas


def filtros() -> pl.Expr:
    """Fila única de filtros: se aplican a todo lo que aparece debajo."""
    ventas = consulta("ventas")
    meses = sorted(ventas["mes"].unique())
    completos = [m for m in meses if MESES_COMPLETOS[0] <= m <= MESES_COMPLETOS[1]] or meses
    izquierda, derecha = st.columns([3, 2])
    desde, hasta = izquierda.select_slider(
        "Mes de compra", options=meses, value=(completos[0], completos[-1])
    )
    regiones = derecha.multiselect(
        "Región del cliente", sorted(ventas["region"].unique()), placeholder="Todas"
    )
    filtro = pl.col("mes").is_between(pl.lit(desde), pl.lit(hasta))
    return filtro & pl.col("region").is_in(regiones) if regiones else filtro


def vista_ventas(filtro: pl.Expr) -> None:
    ventas = consulta("ventas").filter(filtro)
    if ventas.is_empty():
        st.info("No hay ventas con estos filtros.")
        return
    total, pedidos, flete = ventas["ventas"].sum(), ventas["pedidos"].sum(), ventas["flete"].sum()
    a, b, c, d = st.columns(4)
    a.metric("Ventas", reales(total), help="Precio de los ítems, sin flete ni cancelados")
    b.metric("Pedidos", numero(pedidos))
    c.metric("Ticket promedio", reales(razon(total, pedidos)))
    d.metric("Flete promedio", reales(razon(flete, pedidos)), help="Por pedido")

    st.subheader("Ventas por mes")
    por_mes = ventas.group_by("mes").agg(pl.col("ventas").sum()).sort("mes")
    por_mes = con_texto(por_mes, "ventas", reales).with_columns(pl.col("ventas") / 1e6)
    st.altair_chart(linea(por_mes, "ventas", "Ventas", "Millones de R$"), width="stretch")

    izquierda, derecha = st.columns(2, gap="large")
    with izquierda:
        st.subheader("Las 10 categorías con más ventas")
        top = (
            consulta("categorias")
            .filter(filtro)
            .group_by("categoria")
            .agg(pl.col("ventas").sum())
            .with_columns(pl.col("categoria").str.replace_all("_", " "))
            .top_k(10, by="ventas")
        )
        st.altair_chart(
            barras(con_texto(top, "ventas", reales_corto), "categoria", "ventas", "Ventas")
        )
    with derecha:
        st.subheader("Ventas por región")
        region = ventas.group_by("region").agg(pl.col("ventas").sum())
        st.altair_chart(
            barras(con_texto(region, "ventas", reales_corto), "region", "ventas", "Ventas")
        )

    with st.expander("Ver tabla por estado"):
        st.dataframe(
            ventas.group_by("estado", "region")
            .agg(pl.col("pedidos", "ventas", "flete").sum())
            .with_columns((pl.col("ventas") / pl.col("pedidos")).alias("ticket"))
            .sort("ventas", descending=True)
            .with_columns(pl.col("ventas", "flete", "ticket").round(2)),
            hide_index=True,
        )


def resumen_entregas(df: pl.DataFrame, *por: str) -> pl.DataFrame:
    return (
        df.group_by(*por)
        .agg(
            pl.col("pedidos").sum().alias("entregados"),
            pl.col("pedidos").filter(pl.col("tarde")).sum().alias("tardes"),
            pl.col("dias").sum(),
        )
        .with_columns(
            (100 * pl.col("tardes") / pl.col("entregados")).alias("porcentaje"),
            (pl.col("dias") / pl.col("entregados")).alias("dias_promedio"),
        )
        .sort(*por)
    )


def vista_entregas(filtro: pl.Expr) -> None:
    entregas = consulta("entregas").filter(filtro)
    if entregas.is_empty():
        st.info("No hay entregas con estos filtros.")
        return
    total = entregas["pedidos"].sum()
    con_nota = entregas.drop_nulls("nota")
    a, b, c, d = st.columns(4)
    a.metric("Pedidos entregados", numero(total))
    b.metric("Entregados tarde", pct(100 * entregas.filter("tarde")["pedidos"].sum() / total))
    c.metric("Días de entrega", numero(entregas["dias"].sum() / total, 1), help="Promedio")
    d.metric(
        "Calificación promedio",
        numero(razon((con_nota["nota"] * con_nota["pedidos"]).sum(), con_nota["pedidos"].sum()), 2),
        help="De 1 a 5, en pedidos con reseña",
    )

    st.subheader("Pedidos entregados tarde, por mes de compra")
    por_mes = con_texto(resumen_entregas(entregas, "mes"), "porcentaje", pct)
    st.altair_chart(linea(por_mes, "porcentaje", "Entregados tarde", "% de los entregados"))

    izquierda, derecha = st.columns(2, gap="large")
    with izquierda:
        st.subheader("Entregas tarde por región")
        region = con_texto(resumen_entregas(entregas, "region"), "porcentaje", pct)
        st.altair_chart(barras(region, "region", "porcentaje", "Entregados tarde"))
        st.subheader("Días de entrega por región")
        region = con_texto(region, "dias_promedio", lambda x: numero(x, 1))
        st.altair_chart(barras(region, "region", "dias_promedio", "Días promedio"))
    with derecha:
        st.subheader("Calificación según la entrega")
        reparto = (
            con_nota.group_by("tarde", "nota")
            .agg(pl.col("pedidos").sum())
            .with_columns(
                (100 * pl.col("pedidos") / pl.col("pedidos").sum().over("tarde")).alias(
                    "porcentaje"
                ),
                pl.when("tarde")
                .then(pl.lit("Tarde"))
                .otherwise(pl.lit("A tiempo"))
                .alias("entrega"),
            )
        )
        st.altair_chart(notas(con_texto(reparto, "porcentaje", lambda x: f"{numero(x)} %")))

    with st.expander("Ver tabla por estado"):
        st.dataframe(
            resumen_entregas(entregas, "estado", "region")
            .sort("porcentaje", descending=True)
            .select(
                "estado",
                "region",
                "entregados",
                "tardes",
                pl.col("porcentaje").round(1).alias("% tarde"),
                pl.col("dias_promedio").round(1).alias("días promedio"),
            ),
            hide_index=True,
        )


def vista_clientes() -> None:
    st.caption("Todo el historial: el valor de un cliente depende de todas sus compras.")
    rfm = consulta("rfm")
    clientes, ventas = rfm["clientes"].sum(), rfm["ventas"].sum()
    a, b, c = st.columns(3)
    a.metric("Clientes", numero(clientes))
    b.metric("Compraron más de una vez", pct(100 * razon(rfm["recurrentes"].sum(), clientes)))
    c.metric("Gasto promedio por cliente", reales(razon(ventas, clientes)))

    rfm = rfm.with_columns(
        (100 * pl.col("clientes") / clientes).alias("% clientes"),
        (100 * pl.col("ventas") / ventas).alias("% ventas"),
    )
    izquierda, derecha = st.columns(2, gap="large")
    for columna, titulo, valor in (
        (izquierda, "Clientes por segmento", "% clientes"),
        (derecha, "Ventas por segmento", "% ventas"),
    ):
        with columna:
            st.subheader(titulo)
            st.altair_chart(barras(con_texto(rfm, valor, pct), "segmento", valor, titulo))
    with st.expander("¿Qué significa cada segmento?"):
        st.markdown(
            """
Según cuándo fue su última compra, cuántas veces compró y cuánto gastó. La recencia se mide
contra la última venta del dataset, no contra hoy.

| Segmento | Veces que compró | Última compra | Gasto |
|---|---|---|---|
| Recurrentes activos | 2 o más | Entre el 40 % más reciente | Cualquiera |
| Recurrentes por recuperar | 2 o más | Más antigua | Cualquiera |
| Recientes de alto valor | 1 | Entre el 40 % más reciente | Entre el 40 % más alto |
| Recientes | 1 | Entre el 40 % más reciente | Menor |
| Alto valor inactivos | 1 | Más antigua | Entre el 40 % más alto |
| Inactivos | 1 | Más antigua | Menor |
"""
        )

    st.subheader("¿Cuántos vuelven a comprar?")
    st.caption("Cada fila es el grupo de personas que compró por primera vez en ese mes.")
    cohortes = consulta("cohortes").filter(
        pl.col("cohorte") >= MESES_COMPLETOS[0],
        pl.col("mes") <= MESES_COMPLETOS[1],
        pl.col("meses").is_between(1, 12),
    )
    if cohortes.is_empty():
        st.info("Todavía no hay meses suficientes para ver recompras.")
        return
    st.altair_chart(mapa_cohortes(con_texto(cohortes, "retencion", lambda x: f"{numero(x, 2)} %")))
    with st.expander("Ver tabla de recompra"):
        st.dataframe(
            cohortes.sort("meses")
            .pivot("meses", index=["cohorte", "personas"], values="retencion")
            .sort("cohorte"),
            hide_index=True,
        )


def main() -> None:
    st.set_page_config(page_title="Olist", page_icon="📦", layout="wide")
    st.title("Olist: ventas, entregas y clientes")
    vista = st.segmented_control(
        "Vista",
        ["Ventas", "Entregas", "Clientes"],
        default="Ventas",
        required=True,
        label_visibility="collapsed",
    )
    try:
        if vista == "Clientes":
            vista_clientes()
        elif vista == "Entregas":
            vista_entregas(filtros())
        else:
            vista_ventas(filtros())
    except psycopg.OperationalError:
        st.error("No hay conexión con PostgreSQL. Enciéndelo con `docker compose up -d`.")
    except psycopg.errors.UndefinedTable:
        st.error("Faltan las vistas. Créalas cargando: `python -m olist_etl flow --load`.")


main()
