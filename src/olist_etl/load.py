"""Carga de gold a PostgreSQL.

Cómo funciona cada corrida (todo en UNA transacción: o queda todo o no queda nada):

1. Crea el esquema si no existe (sql/schema.sql) y actualiza las vistas (sql/views.sql).
2. Sube cada tabla gold a una tabla temporal de staging con COPY (rápido, sin INSERT fila a fila).
3. Dimensiones con SCD tipo 2. Vendedores y productos se comparan contra el almacén:
   - si cambió un atributo tipo 2 (p. ej. la dirección) se cierra la versión actual
     (valid_to = momento de la carga) y se inserta una versión nueva;
   - si solo cambió un atributo tipo 1 (p. ej. número de pedidos) se actualiza en el lugar;
   - si la llave es nueva se inserta con valid_from = 1900-01-01.
   Los clientes ya traen su historial desde gold: el almacén se iguala a ese historial y los
   hechos que apuntaban a otra versión se reasignan.
4. Hechos con upsert (INSERT ... ON CONFLICT DO UPDATE): solo se reescriben las filas cuyo
   contenido cambió (comparando row_hash). Cada hecho se une a la versión de la dimensión que
   estaba vigente en la fecha de compra (join "point in time").
5. Concilia el almacén completo contra gold y registra todo en etl_load_log.

Solo se suben los hechos de los pedidos nuevos o modificados. Las huellas de lo ya cargado
viven en etl_order_state y se actualizan en la misma transacción que los datos, así que nunca
dicen que se cargó algo que no está. Un pedido que deja de venir en el origen no se borra (el
archivo podría estar incompleto): se conserva, se marca con missing_since y se avisa.

Correr la carga dos veces con los mismos datos no cambia nada (idempotente).
"""

from __future__ import annotations

import io
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path

import polars as pl
import psycopg
from psycopg import sql

from olist_etl.incremental import STATE_SCHEMA, Changes, diff, order_fingerprints
from olist_etl.logging_setup import log
from olist_etl.monitor import new_run_id

logger = logging.getLogger(__name__)

SCHEMA = "olist_dw"


class LoadIntegrityError(Exception):
    """El almacén no cuadra con gold después de la carga."""


@dataclass(frozen=True)
class DimSpec:
    table: str
    natural_key: str
    sk: str
    scd2: tuple[str, ...]  # cambios aquí crean una versión nueva
    scd1: tuple[str, ...] = ()  # cambios aquí se sobrescriben en la versión actual
    from_source: bool = False  # gold ya trae las versiones con su vigencia


@dataclass(frozen=True)
class DimLookup:
    natural_key: str  # columna en gold
    dim: str
    sk: str


@dataclass(frozen=True)
class FactSpec:
    table: str
    primary_key: tuple[str, ...]
    columns: tuple[str, ...]  # columnas que se copian tal cual
    lookups: tuple[DimLookup, ...] = field(default=())
    as_of: str = "order_purchase_timestamp"


DIMS = (
    DimSpec(
        "dim_customer",
        "customer_unique_id",
        "customer_sk",
        scd2=(
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
            "customer_lat",
            "customer_lng",
        ),
        scd1=("first_purchase_at", "orders_count"),
        from_source=True,
    ),
    DimSpec(
        "dim_seller",
        "seller_id",
        "seller_sk",
        scd2=("seller_zip_code_prefix", "seller_city", "seller_state", "seller_lat", "seller_lng"),
    ),
    DimSpec(
        "dim_product",
        "product_id",
        "product_sk",
        scd2=(
            "product_category_name",
            "product_category_name_english",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "product_volume_cm3",
        ),
        scd1=("product_name_length", "product_description_length", "product_photos_qty"),
    ),
)

CUSTOMER = DimLookup("customer_unique_id", "dim_customer", "customer_sk")
FACTS = (
    FactSpec(
        "fact_order_items",
        ("order_id", "order_item_id"),
        columns=(
            "order_id",
            "order_item_id",
            "purchase_date_key",
            "order_purchase_timestamp",
            "order_status",
            "shipping_limit_date",
            "price",
            "freight_value",
            "item_total_value",
        ),
        lookups=(
            CUSTOMER,
            DimLookup("seller_id", "dim_seller", "seller_sk"),
            DimLookup("product_id", "dim_product", "product_sk"),
        ),
    ),
    FactSpec(
        "fact_orders",
        ("order_id",),
        columns=(
            "order_id",
            "purchase_date_key",
            "delivered_date_key",
            "estimated_date_key",
            "order_status",
            "order_purchase_timestamp",
            "items_count",
            "sellers_count",
            "items_value",
            "freight_value",
            "payment_value",
            "payments_count",
            "max_installments",
            "main_payment_type",
            "review_score",
            "has_comment",
            "approval_hours",
            "delivery_days",
            "estimated_delivery_days",
            "is_late",
            "has_date_inconsistency",
            "has_payment_mismatch",
        ),
        lookups=(CUSTOMER,),
    ),
)

HISTORY_DIMS = tuple(d.table for d in DIMS if d.from_source)

DATE_COLUMNS = (
    "date_key",
    "date",
    "year",
    "quarter",
    "month",
    "month_name",
    "year_month",
    "day",
    "day_of_week",
    "day_name",
    "is_weekend",
)


@dataclass
class LoadStats:
    table: str
    rows_staged: int
    inserted: int = 0
    updated: int = 0
    closed: int = 0


# ------------------------------------------------------------------------- SQL utilitario


def _ids(cols) -> sql.Composed:
    return sql.SQL(", ").join(map(sql.Identifier, cols))


def _prefixed(alias: str, cols) -> sql.Composed:
    return sql.SQL(", ").join(sql.Identifier(alias, c) for c in cols)


def _hash(alias: str, cols) -> sql.Composed:
    """md5 de los valores separados por '|'. Los nulos se marcan para no confundirlos con ''."""
    parts = [sql.SQL("coalesce({}::text, '<null>')").format(sql.Identifier(alias, c)) for c in cols]
    return sql.SQL("md5(concat_ws('|', {}))").format(sql.SQL(", ").join(parts))


def apply_schema(conn: psycopg.Connection) -> None:
    for script in ("schema.sql", "views.sql"):
        conn.execute(files("olist_etl").joinpath("sql", script).read_text(encoding="utf-8"))
    conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(SCHEMA)))


def stage(conn: psycopg.Connection, name: str, df: pl.DataFrame, like: str, extra=()) -> None:
    """Crea una tabla temporal con los tipos de la tabla destino y la llena con COPY."""
    target_cols = [c for c in df.columns if c not in {e for e, _ in extra}]
    conn.execute(
        sql.SQL("CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT {} FROM {} WHERE false").format(
            sql.Identifier(name), _ids(target_cols), sql.Identifier(like)
        )
    )
    for col, pg_type in extra:
        conn.execute(
            sql.SQL("ALTER TABLE {} ADD COLUMN {} {}").format(
                sql.Identifier(name), sql.Identifier(col), sql.SQL(pg_type)
            )
        )
    buf = io.BytesIO()
    df.write_csv(buf, datetime_format="%Y-%m-%d %H:%M:%S%.f", null_value="")
    copy_sql = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(
        sql.Identifier(name), _ids(df.columns)
    )
    with conn.cursor() as cur, cur.copy(copy_sql) as copy:
        copy.write(buf.getvalue())


# ---------------------------------------------------------------------------- dimensiones


def load_dim_date(conn: psycopg.Connection, df: pl.DataFrame) -> LoadStats:
    stage(conn, "stg_dim_date", df.select(DATE_COLUMNS), like="dim_date")
    cur = conn.execute(
        sql.SQL(
            "INSERT INTO dim_date ({cols}) SELECT {cols} FROM stg_dim_date "
            "ON CONFLICT (date_key) DO NOTHING"
        ).format(cols=_ids(DATE_COLUMNS))
    )
    return LoadStats("dim_date", df.height, inserted=cur.rowcount)


def load_scd2(
    conn: psycopg.Connection, spec: DimSpec, df: pl.DataFrame, run_id: str, ts: datetime
) -> LoadStats:
    stg = f"stg_{spec.table}"
    attrs = spec.scd2 + spec.scd1
    stage(conn, stg, df.select(spec.natural_key, *attrs), like=spec.table)
    stats = LoadStats(spec.table, df.height)
    d, s = sql.Identifier(spec.table), sql.Identifier(stg)
    nk = sql.Identifier(spec.natural_key)
    same_key_current = sql.SQL("t.{nk} = s.{nk} AND t.is_current").format(nk=nk)
    new_hash = _hash("s", spec.scd2)

    # 1) Tipo 1: misma versión, solo cambian atributos que no generan historia.
    if spec.scd1:
        cur = conn.execute(
            sql.SQL(
                "UPDATE {d} t SET {sets} FROM {s} s WHERE {k} AND t.row_hash = {h} "
                "AND ({tcols}) IS DISTINCT FROM ({scols})"
            ).format(
                d=d,
                s=s,
                k=same_key_current,
                h=new_hash,
                sets=sql.SQL(", ").join(
                    sql.SQL("{c} = s.{c}").format(c=sql.Identifier(c)) for c in spec.scd1
                ),
                tcols=_prefixed("t", spec.scd1),
                scols=_prefixed("s", spec.scd1),
            )
        )
        stats.updated = cur.rowcount

    # 2) Tipo 2: cerrar la versión actual cuando cambió algún atributo con historia.
    cur = conn.execute(
        sql.SQL(
            "UPDATE {d} t SET valid_to = %(ts)s, is_current = false "
            "FROM {s} s WHERE {k} AND t.row_hash <> {h}"
        ).format(d=d, s=s, k=same_key_current, h=new_hash),
        {"ts": ts},
    )
    stats.closed = cur.rowcount

    # 3) Insertar llaves nuevas y las versiones nuevas de las que se cerraron.
    cur = conn.execute(
        sql.SQL(
            "INSERT INTO {d} ({nk}, {attrs}, row_hash, valid_from, loaded_run_id) "
            "SELECT s.{nk}, {sattrs}, {h}, "
            "  CASE WHEN EXISTS (SELECT 1 FROM {d} x WHERE x.{nk} = s.{nk}) "
            "       THEN %(ts)s ELSE TIMESTAMP '1900-01-01' END, %(run)s "
            "FROM {s} s "
            "WHERE NOT EXISTS (SELECT 1 FROM {d} t WHERE {k})"
        ).format(
            d=d,
            s=s,
            nk=nk,
            k=same_key_current,
            attrs=_ids(attrs),
            sattrs=_prefixed("s", attrs),
            h=new_hash,
        ),
        {"ts": ts, "run": run_id},
    )
    stats.inserted = cur.rowcount
    return stats


def load_history(
    conn: psycopg.Connection, spec: DimSpec, df: pl.DataFrame, run_id: str
) -> LoadStats:
    """Iguala las versiones del almacén a las de gold. Una versión es (llave natural, valid_from).

    Las que sobran quedan con vigencia vacía para que ningún hecho las use; remove_void_versions
    las borra cuando sus hechos ya se reasignaron.
    """
    stg = f"stg_{spec.table}"
    attrs = spec.scd2 + spec.scd1
    validity = ("valid_from", "valid_to", "is_current")
    stage(conn, stg, df.select(spec.natural_key, *attrs, *validity), like=spec.table)
    stats = LoadStats(spec.table, df.height)
    synced = (*attrs, "valid_to", "is_current")
    names = {
        "d": sql.Identifier(spec.table),
        "s": sql.Identifier(stg),
        "nk": sql.Identifier(spec.natural_key),
        "h": _hash("s", spec.scd2),
        "sets": sql.SQL(", ").join(
            sql.SQL("{c} = s.{c}").format(c=sql.Identifier(c)) for c in synced
        ),
        "tcols": _prefixed("t", synced),
        "scols": _prefixed("s", synced),
    }

    conn.execute(
        sql.SQL(
            "UPDATE {d} t SET valid_to = valid_from, is_current = false "
            "WHERE EXISTS (SELECT 1 FROM {s} s WHERE s.{nk} = t.{nk}) AND NOT EXISTS "
            "(SELECT 1 FROM {s} s WHERE s.{nk} = t.{nk} AND s.valid_from = t.valid_from)"
        ).format(**names)
    )
    # Primero se cierran versiones: solo puede haber una actual por llave.
    update = (
        "UPDATE {d} t SET {sets}, row_hash = {h} FROM {s} s "
        "WHERE t.{nk} = s.{nk} AND t.valid_from = s.valid_from AND "
    )
    cur = conn.execute(sql.SQL(update + "t.is_current AND NOT s.is_current").format(**names))
    stats.closed = cur.rowcount
    cur = conn.execute(
        sql.SQL(update + "({tcols}) IS DISTINCT FROM ({scols})").format(**names),
    )
    stats.updated = cur.rowcount
    cols = (spec.natural_key, *attrs, *validity)
    cur = conn.execute(
        sql.SQL(
            "INSERT INTO {d} ({cols}, row_hash, loaded_run_id) SELECT {vals}, {h}, %s FROM {s} s "
            "WHERE NOT EXISTS (SELECT 1 FROM {d} t "
            "WHERE t.{nk} = s.{nk} AND t.valid_from = s.valid_from)"
        ).format(**names, cols=_ids(cols), vals=_prefixed("s", cols)),
        [run_id],
    )
    stats.inserted = cur.rowcount
    return stats


def reassign_facts(conn: psycopg.Connection) -> int:
    """Apunta cada hecho a la versión vigente en su fecha, aunque el pedido no haya cambiado."""
    total = 0
    for fact in FACTS:
        for lk in fact.lookups:
            if lk.dim not in HISTORY_DIMS:
                continue
            cur = conn.execute(
                sql.SQL(
                    "UPDATE {f} f SET {sk} = n.{sk}, updated_at = now() FROM {d} o, {d} n "
                    "WHERE o.{sk} = f.{sk} AND n.{nk} = o.{nk} AND n.{sk} <> f.{sk} "
                    "AND f.{asof} >= n.valid_from AND f.{asof} < n.valid_to"
                ).format(
                    f=sql.Identifier(fact.table),
                    d=sql.Identifier(lk.dim),
                    sk=sql.Identifier(lk.sk),
                    nk=sql.Identifier(lk.natural_key),
                    asof=sql.Identifier(fact.as_of),
                )
            )
            total += cur.rowcount
    return total


def remove_void_versions(conn: psycopg.Connection) -> None:
    for dim in HISTORY_DIMS:
        conn.execute(
            sql.SQL("DELETE FROM {} WHERE valid_to = valid_from").format(sql.Identifier(dim))
        )


# --------------------------------------------------------------------------------- hechos


def load_fact(conn: psycopg.Connection, spec: FactSpec, df: pl.DataFrame, run_id: str) -> LoadStats:
    stg = f"stg_{spec.table}"
    extra = [(lk.natural_key, "TEXT") for lk in spec.lookups]
    stage(
        conn,
        stg,
        df.select(*spec.columns, *[lk.natural_key for lk in spec.lookups]),
        like=spec.table,
        extra=extra,
    )
    joins, sk_cols, sk_exprs = [], [], []
    for i, lk in enumerate(spec.lookups):
        alias = f"d{i}"
        joins.append(
            sql.SQL(
                "LEFT JOIN {dim} {a} ON {a}.{nk} = s.{nk} "
                "AND s.{asof} >= {a}.valid_from AND s.{asof} < {a}.valid_to"
            ).format(
                dim=sql.Identifier(lk.dim),
                a=sql.Identifier(alias),
                nk=sql.Identifier(lk.natural_key),
                asof=sql.Identifier(spec.as_of),
            )
        )
        sk_cols.append(lk.sk)
        sk_exprs.append(sql.Identifier(alias, lk.sk))

    # Antes de escribir: ningún hecho puede quedar sin su versión de dimensión.
    unresolved = conn.execute(
        sql.SQL("SELECT count(*) FROM {s} s {joins} WHERE {cond}").format(
            s=sql.Identifier(stg),
            joins=sql.SQL(" ").join(joins),
            cond=sql.SQL(" OR ").join(sql.SQL("{} IS NULL").format(e) for e in sk_exprs),
        )
    ).fetchone()[0]
    if unresolved:
        raise LoadIntegrityError(f"{spec.table}: {unresolved} filas sin dimensión vigente")

    all_cols = list(spec.columns) + sk_cols
    updatable = [c for c in all_cols if c not in spec.primary_key]
    hash_cols = list(spec.columns) + [lk.natural_key for lk in spec.lookups]
    cur = conn.execute(
        sql.SQL(
            "INSERT INTO {f} ({cols}, row_hash, loaded_run_id) "
            "SELECT {scols}, {sks}, {h}, %(run)s FROM {s} s {joins} "
            "ON CONFLICT ({pk}) DO UPDATE SET {sets}, row_hash = EXCLUDED.row_hash, "
            "  loaded_run_id = EXCLUDED.loaded_run_id, updated_at = now() "
            "WHERE {f}.row_hash IS DISTINCT FROM EXCLUDED.row_hash "
            "RETURNING (xmax = 0) AS inserted"
        ).format(
            f=sql.Identifier(spec.table),
            s=sql.Identifier(stg),
            cols=_ids(all_cols),
            scols=_prefixed("s", spec.columns),
            sks=sql.SQL(", ").join(sk_exprs),
            h=_hash("s", hash_cols),
            joins=sql.SQL(" ").join(joins),
            pk=_ids(spec.primary_key),
            sets=sql.SQL(", ").join(
                sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in updatable
            ),
        ),
        {"run": run_id},
    )
    flags = [row[0] for row in cur.fetchall()]
    return LoadStats(spec.table, df.height, inserted=sum(flags), updated=flags.count(False))


# --------------------------------------------------------------------- estado incremental


def read_state(conn: psycopg.Connection) -> pl.DataFrame:
    rows = conn.execute("SELECT order_id, fingerprint FROM etl_order_state").fetchall()
    return pl.DataFrame(rows, schema=STATE_SCHEMA, orient="row")


def save_state(conn: psycopg.Connection, current: pl.DataFrame, changes: Changes) -> None:
    changed = current.join(changes.to_process, on="order_id", how="semi")
    stage(conn, "stg_order_state", changed, like="etl_order_state")
    conn.execute(
        "INSERT INTO etl_order_state (order_id, fingerprint) "
        "SELECT order_id, fingerprint FROM stg_order_state "
        "ON CONFLICT (order_id) DO UPDATE "
        "SET fingerprint = EXCLUDED.fingerprint, updated_at = now()"
    )
    conn.execute(
        "UPDATE etl_order_state SET missing_since = now() "
        "WHERE missing_since IS NULL AND order_id = ANY(%s)",
        [changes.missing],
    )
    conn.execute(
        "UPDATE etl_order_state SET missing_since = NULL "
        "WHERE missing_since IS NOT NULL AND NOT order_id = ANY(%s)",
        [changes.missing],
    )


# -------------------------------------------------------------------------- conciliación

# Los pedidos que ya no vienen en el origen siguen en el almacén, pero no en gold.
IN_SOURCE = (
    "NOT EXISTS (SELECT 1 FROM etl_order_state e "
    "WHERE e.order_id = f.order_id AND e.missing_since IS NOT NULL)"
)


def reconcile_warehouse(conn: psycopg.Connection, gold: dict[str, pl.DataFrame]) -> dict:
    """Los hechos del almacén deben tener las mismas filas y el mismo dinero que gold."""
    checks = {
        "fact_order_items.filas": (
            gold["fact_order_items"].height,
            f"SELECT count(*) FROM fact_order_items f WHERE {IN_SOURCE}",
        ),
        "fact_order_items.ventas_centavos": (
            round(gold["fact_order_items"]["price"].sum() * 100),
            "SELECT round(coalesce(sum(price), 0) * 100) FROM fact_order_items f "
            f"WHERE {IN_SOURCE}",
        ),
        "fact_orders.filas": (
            gold["fact_orders"].height,
            f"SELECT count(*) FROM fact_orders f WHERE {IN_SOURCE}",
        ),
        "fact_orders.pagos_centavos": (
            round(gold["fact_orders"]["payment_value"].sum() * 100),
            "SELECT round(coalesce(sum(payment_value), 0) * 100) FROM fact_orders f "
            f"WHERE {IN_SOURCE}",
        ),
    }
    for dim in DIMS:
        if dim.from_source:
            checks[f"{dim.table}.versiones"] = (
                gold[dim.table].height,
                f"SELECT count(*) FROM {dim.table} "
                f"WHERE {dim.natural_key} IN (SELECT {dim.natural_key} FROM stg_{dim.table})",
            )
            continue
        checks[f"{dim.table}.versiones_actuales"] = (
            gold[dim.table].height,
            f"SELECT count(*) FROM {dim.table} JOIN stg_{dim.table} USING ({dim.natural_key}) "
            "WHERE is_current",
        )
    result, failed = {}, {}
    for name, (expected, query) in checks.items():
        got = int(conn.execute(query).fetchone()[0])
        result[name] = got
        if got != expected:
            failed[name] = {"gold": expected, "almacen": got}
    if failed:
        raise LoadIntegrityError(f"El almacén no cuadra con gold: {failed}")
    return result


# ------------------------------------------------------------------------------ orquesta


def read_gold(gold_dir: Path) -> dict[str, pl.DataFrame]:
    names = ["dim_date"] + [d.table for d in DIMS] + [f.table for f in FACTS]
    missing = [n for n in names if not (gold_dir / f"{n}.parquet").exists()]
    if missing:
        raise FileNotFoundError(
            f"Faltan tablas en gold: {missing}. Corre primero: python -m olist_etl gold"
        )
    return {n: pl.read_parquet(gold_dir / f"{n}.parquet") for n in names}


def run_load(
    gold_dir: Path, dsn: str, run_id: str | None = None, force: bool = False
) -> list[LoadStats]:
    """Con `force` sube todos los hechos, no solo los de los pedidos que cambiaron."""
    gold = read_gold(gold_dir)
    current = order_fingerprints(*[gold[f.table] for f in FACTS])
    run_id = run_id or new_run_id()
    load_ts = datetime.now(UTC).replace(tzinfo=None)
    results: list[LoadStats] = []

    with psycopg.connect(dsn) as conn, conn.transaction():
        apply_schema(conn)
        changes = diff(current, read_state(conn))
        if force:
            changes = Changes(current["order_id"].to_list(), [], changes.missing)
        log(
            logger,
            "pedidos por cargar",
            run_id=run_id,
            nuevos=len(changes.new),
            modificados=len(changes.modified),
            sin_cambios=current.height - changes.to_process.height,
        )
        if changes.missing:
            log(
                logger,
                "pedidos del almacén que ya no vienen en el origen, se conservan",
                logging.WARNING,
                run_id=run_id,
                pedidos=len(changes.missing),
                ejemplos=changes.missing[:5],
            )
        delta = {
            f.table: gold[f.table].join(changes.to_process, on="order_id", how="semi")
            for f in FACTS
        }

        timings = []
        for step in (
            lambda: load_dim_date(conn, gold["dim_date"]),
            *[
                lambda d=d: (
                    load_history(conn, d, gold[d.table], run_id)
                    if d.from_source
                    else load_scd2(conn, d, gold[d.table], run_id, load_ts)
                )
                for d in DIMS
            ],
            *[lambda f=f: load_fact(conn, f, delta[f.table], run_id) for f in FACTS],
        ):
            started = datetime.now(UTC)
            stats = step()
            timings.append((started, datetime.now(UTC)))
            results.append(stats)
            log(logger, "tabla cargada", run_id=run_id, **stats.__dict__)

        reassigned = reassign_facts(conn)
        if reassigned:
            log(logger, "hechos reasignados a otra versión", run_id=run_id, filas=reassigned)
        remove_void_versions(conn)
        save_state(conn, current, changes)
        totals = reconcile_warehouse(conn, gold)
        log(logger, "conciliación gold vs almacén correcta", run_id=run_id, **totals)

        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO etl_load_log VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                [
                    (run_id, r.table, r.rows_staged, r.inserted, r.updated, r.closed, s, e)
                    for r, (s, e) in zip(results, timings, strict=True)
                ],
            )
    return results


def changed_rows(results: list[LoadStats]) -> int:
    return sum(r.inserted + r.updated + r.closed for r in results)


def format_stats(results: list[LoadStats]) -> str:
    head = f"{'tabla':<20}{'staging':>10}{'insert':>10}{'update':>10}{'cerradas':>10}"
    rows = [
        f"{r.table:<20}{r.rows_staged:>10,}{r.inserted:>10,}{r.updated:>10,}{r.closed:>10,}"
        for r in results
    ]
    return "\n".join([head, *rows])
