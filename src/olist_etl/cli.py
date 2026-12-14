"""Punto de entrada: python -m olist_etl <comando>.

Etapas en orden: extract -> quality -> transform -> gold -> load.
`run` ejecuta las cuatro primeras; con --load también carga a PostgreSQL.
`flow` hace lo mismo que `run`, orquestado con Prefect y con reintentos.
Gold y load solo procesan los pedidos que cambiaron; con --force se reprocesa todo.
`status` muestra las últimas corridas y avisa si algo anda mal.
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
from olist_etl.monitor import find_alerts, format_status, new_run_id, read_runs, track
from olist_etl.quality import QualityError, format_table, raise_on_errors, run_quality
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
    p_status = sub.add_parser("status", help="últimas corridas y alertas")
    p_status.add_argument("--last", type=int, default=10, help="cuántas corridas mostrar")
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

    if args.command == "status":
        runs = read_runs(s.reports_dir)
        print(format_status(runs, args.last))
        return 1 if find_alerts(runs) else 0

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

    run_id = new_run_id()
    if args.command == "extract" or is_run:
        with track(run_id, "extract") as info:
            extracted = run_extract(s.raw_dir, s.bronze_dir, force=args.force)
            info["rows"] = sum(r.rows for r in extracted)

    if args.command == "quality" or is_run:
        try:
            with track(run_id, "quality") as info:
                results, path = run_quality(s.bronze_dir, s.reports_dir)
                info["warnings"] = sum(r.severity == "warning" for r in results)
                print(format_table(results))
                print(f"\nReporte: {path}")
                raise_on_errors(results, path)
        except QualityError:
            return 1

    if args.command == "transform" or is_run:
        with track(run_id, "transform") as info:
            transformed = run_transform(s.bronze_dir, s.silver_dir)
            info["rows"] = sum(r.rows_out for r in transformed)
        print(format_results(transformed))

    if args.command == "gold" or is_run:
        with track(run_id, "gold") as info:
            gold = run_gold(s.silver_dir, s.gold_dir, force=args.force)
            info["rows"] = sum(r.rows for r in gold)
        for r in gold:
            print(f"{r.table:<20}{r.rows:>10,}")

    if args.command == "load" or (is_run and args.load):
        # Import tardío: las etapas anteriores no necesitan el driver de PostgreSQL.
        from olist_etl.load import changed_rows, format_stats, run_load

        with track(run_id, "load") as info:
            loaded = run_load(s.gold_dir, s.pg_dsn, run_id=run_id, force=args.force)
            info["rows"] = changed_rows(loaded)
        print(format_stats(loaded))
    return 0


if __name__ == "__main__":
    sys.exit(main())
