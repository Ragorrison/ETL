"""Punto de entrada: python -m olist_etl <comando>.

Etapas en orden: extract -> quality -> transform -> gold -> load.
`run` ejecuta las cuatro primeras; con --load también carga a PostgreSQL.
`flow` hace lo mismo que `run`, orquestado con Prefect y con reintentos.
Gold y load solo procesan los pedidos que cambiaron; con --force se reprocesa todo.
`simulate` genera los CSV como se veían en una fecha, para probar las cargas incrementales.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date
from pathlib import Path

from olist_etl.config import get_settings
from olist_etl.extract import run_extract
from olist_etl.gold import run_gold
from olist_etl.logging_setup import setup_logging
from olist_etl.quality import format_table, run_quality
from olist_etl.simulate import run_simulate
from olist_etl.transform import format_results, run_transform


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="olist_etl", description="Pipeline ETL de Olist")
    sub = parser.add_subparsers(dest="command", required=True)

    p_extract = sub.add_parser("extract", help="CSV crudos -> Parquet bronze")
    p_extract.add_argument("--force", action="store_true", help="reprocesa aunque no haya cambios")
    sub.add_parser("quality", help="chequeos de calidad sobre bronze")
    sub.add_parser("transform", help="bronze -> silver (limpieza y tipado)")
    p_gold = sub.add_parser("gold", help="silver -> gold (modelo estrella + conciliación)")
    p_gold.add_argument("--force", action="store_true", help="recalcula todos los pedidos")
    p_load = sub.add_parser("load", help="gold -> PostgreSQL (upserts y SCD tipo 2)")
    p_load.add_argument("--force", action="store_true", help="sube todos los pedidos")
    p_run = sub.add_parser("run", help="extract + quality + transform + gold")
    p_run.add_argument("--force", action="store_true")
    p_run.add_argument("--load", action="store_true", help="además carga a PostgreSQL")

    p_flow = sub.add_parser("flow", help="igual que run, orquestado con Prefect (reintentos)")
    p_flow.add_argument("--force", action="store_true")
    p_flow.add_argument("--load", action="store_true", help="además carga a PostgreSQL")
    p_sim = sub.add_parser("simulate", help="genera los CSV como se veían en una fecha")
    p_sim.add_argument("--until", type=date.fromisoformat, required=True, help="AAAA-MM-DD")
    p_sim.add_argument("--source", type=Path, default=Path("data/raw"), help="CSV originales")
    p_sim.add_argument("--out", type=Path, default=Path("data/sim/raw"), help="carpeta de salida")

    args = parser.parse_args(argv)
    s = get_settings()
    setup_logging(s.log_level)
    is_run = args.command == "run"

    if args.command == "simulate":
        run_simulate(args.source, args.out, args.until)
        return 0

    if args.command == "flow":
        # Sin estadísticas de uso de Prefect, salvo que el entorno diga otra cosa.
        # Debe ir antes del import, que es cuando Prefect lee su configuración.
        os.environ.setdefault("PREFECT_SERVER_ANALYTICS_ENABLED", "false")
        os.environ.setdefault("DO_NOT_TRACK", "1")

        # Import tardío: Prefect es una dependencia opcional y tarda en importarse.
        from olist_etl.flow import olist_flow

        # Prefect habla con su API por HTTP: sin esto, cada petición sale como una línea de log.
        logging.getLogger("httpx").setLevel(logging.WARNING)
        state = olist_flow(force=args.force, load=args.load, return_state=True)
        return 0 if state.is_completed() else 1

    if args.command == "extract" or is_run:
        run_extract(s.raw_dir, s.bronze_dir, force=args.force)

    if args.command == "quality" or is_run:
        results, path = run_quality(s.bronze_dir, s.reports_dir)
        print(format_table(results))
        print(f"\nReporte: {path}")
        if any(r.severity == "error" for r in results):
            return 1

    if args.command == "transform" or is_run:
        print(format_results(run_transform(s.bronze_dir, s.silver_dir)))

    if args.command == "gold" or is_run:
        for r in run_gold(s.silver_dir, s.gold_dir, force=args.force):
            print(f"{r.table:<20}{r.rows:>10,}")

    if args.command == "load" or (is_run and args.load):
        # Import tardío: las etapas anteriores no necesitan el driver de PostgreSQL.
        from olist_etl.load import format_stats, run_load

        print(format_stats(run_load(s.gold_dir, s.pg_dsn, force=args.force)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
