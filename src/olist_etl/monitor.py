"""Diario de corridas: qué etapa corrió, cuánto tardó, cuántas filas movió y por qué falló.

Es un archivo (data/reports/runs.jsonl) y no una tabla porque debe sobrevivir a los fallos:
etl_load_log se escribe en la misma transacción que los datos, así que si la carga falla se
deshace con ella, y si PostgreSQL está caído no hay dónde escribir.

Cada etapa deja dos líneas: "running" al empezar y "ok" o "failed" al terminar. Si el proceso
muere a la mitad solo queda la primera, y así se nota.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from statistics import median

from olist_etl.config import get_settings
from olist_etl.logging_setup import log

logger = logging.getLogger("olist_etl.monitor")
JOURNAL = "runs.jsonl"
MAX_ROW_DROP = 0.10  # avisa si el origen trae 10 % menos filas que la corrida anterior
SLOW_FACTOR = 3  # avisa si la corrida tarda 3 veces la mediana de las anteriores
MIN_HISTORY = 5  # con menos corridas la mediana no dice nada


@dataclass
class Run:
    run_id: str
    started_at: str
    stages: dict[str, dict] = field(default_factory=dict)  # último evento de cada etapa
    attempts: int = 0

    @property
    def status(self) -> str:
        states = {e["status"] for e in self.stages.values()}
        return next((s for s in ("failed", "running") if s in states), "ok")

    @property
    def seconds(self) -> float:
        return sum(e.get("seconds", 0) for e in self.stages.values())


def new_run_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]


def _write(event: dict) -> None:
    """Un diario que no se puede escribir no debe tumbar el pipeline: solo avisa."""
    try:
        path = get_settings().reports_dir / JOURNAL
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
    except OSError as exc:
        log(logger, "no se pudo escribir el diario", logging.WARNING, error=str(exc))


@contextmanager
def track(run_id: str, stage: str) -> Iterator[dict]:
    """Registra una etapa. Quien la usa puede anotar datos: `info["rows"] = 100`."""
    info: dict = {}
    event = {"run_id": run_id, "stage": stage}
    started = time.perf_counter()

    def finish(status: str, **extra) -> None:
        seconds = round(time.perf_counter() - started, 2)
        _write({**event, "at": _now(), "status": status, "seconds": seconds, **info, **extra})

    _write({**event, "at": _now(), "status": "running"})
    try:
        yield info
    except BaseException as exc:  # también Ctrl+C: la etapa no terminó
        finish("failed", error=f"{type(exc).__name__}: {exc}"[:500])
        raise
    finish("ok")


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def read_runs(reports_dir: Path) -> list[Run]:
    """Corridas en orden, de la más vieja a la más reciente."""
    path = reports_dir / JOURNAL
    if not path.exists():
        return []
    runs: dict[str, Run] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue  # línea a medias: el proceso murió mientras escribía
        run = runs.setdefault(event["run_id"], Run(event["run_id"], event["at"]))
        run.stages[event["stage"]] = event
        run.attempts += event["status"] == "running"
    return list(runs.values())


def find_alerts(runs: list[Run]) -> list[str]:
    """Revisa la última corrida sola y contra las anteriores que terminaron bien."""
    if not runs:
        return []
    last, alerts = runs[-1], []
    for stage, event in last.stages.items():
        if event["status"] == "failed":
            alerts.append(f"{stage} falló: {event.get('error', 'sin detalle')}")
        elif event["status"] == "running":
            alerts.append(f"{stage} no terminó: sigue corriendo o el proceso se cortó")

    good = [r for r in runs[:-1] if r.status == "ok"]
    rows = last.stages.get("extract", {}).get("rows")
    before = [r.stages["extract"]["rows"] for r in good if "rows" in r.stages.get("extract", {})]
    if rows is not None and before and rows < before[-1] * (1 - MAX_ROW_DROP):
        alerts.append(f"el origen trae {rows:,} filas y la corrida anterior traía {before[-1]:,}")

    # Solo se comparan corridas con las mismas etapas: `run` sin --load siempre es más rápida.
    similar = [r.seconds for r in good if r.stages.keys() == last.stages.keys()]
    if len(similar) >= MIN_HISTORY and last.seconds > median(similar) * SLOW_FACTOR:
        alerts.append(f"tardó {last.seconds:.0f} s; lo normal son {median(similar):.0f} s")
    return alerts


def format_status(runs: list[Run], last: int = 10) -> str:
    if not runs:
        return "Todavía no hay corridas registradas."
    lines = [f"{'corrida':<24}{'estado':<10}{'segundos':>9}{'reintentos':>12}  etapas"]
    for r in runs[-last:]:
        detail = " ".join(
            f"{name}={e['seconds']:.1f}s" if "seconds" in e else f"{name}=?"
            for name, e in r.stages.items()
        )
        retries = r.attempts - len(r.stages)
        lines.append(f"{r.run_id:<24}{r.status:<10}{r.seconds:>9.1f}{retries:>12}  {detail}")
    alerts = find_alerts(runs)
    lines.append("")
    lines += [f"ALERTA  {a}" for a in alerts] or ["Última corrida sin alertas."]
    return "\n".join(lines)
