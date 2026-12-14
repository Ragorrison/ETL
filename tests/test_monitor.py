"""Pruebas del diario de corridas y de las alertas."""

from __future__ import annotations

import json

import pytest

from olist_etl import cli
from olist_etl.config import get_settings
from olist_etl.monitor import JOURNAL, Run, find_alerts, format_status, read_runs, track


@pytest.fixture(autouse=True)
def work_dir(raw_dir, tmp_path, monkeypatch):
    for layer in ("raw", "bronze", "silver", "gold", "reports"):
        monkeypatch.setenv(f"OLIST_{layer.upper()}_DIR", str(tmp_path / layer))
    get_settings.cache_clear()
    yield tmp_path
    get_settings.cache_clear()


def make_run(rows: int = 100, seconds: float = 10, status: str = "ok") -> Run:
    return Run("r", "", {"extract": {"status": status, "seconds": seconds, "rows": rows}})


def test_corrida_completa_queda_registrada(work_dir):
    assert cli.main(["run"]) == 0
    [run] = read_runs(work_dir / "reports")
    assert run.status == "ok"
    assert list(run.stages) == ["extract", "quality", "transform", "gold"]
    assert run.stages["extract"]["rows"] > 0
    assert cli.main(["status"]) == 0


def test_un_fallo_queda_registrado_con_su_causa(work_dir, capsys):
    (work_dir / "raw" / "olist_orders_dataset.csv").unlink()
    with pytest.raises(FileNotFoundError):
        cli.main(["run"])
    assert cli.main(["status"]) == 1
    assert "ALERTA  extract falló: FileNotFoundError" in capsys.readouterr().out


def test_proceso_cortado_se_nota(work_dir):
    with track("r1", "load"):
        pass
    path = work_dir / "reports" / JOURNAL
    first = path.read_text(encoding="utf-8").splitlines()[0]
    path.write_text(first + '\n{"run_id": "r1", "sta', encoding="utf-8")
    runs = read_runs(work_dir / "reports")
    assert runs[0].status == "running"
    assert "no terminó" in find_alerts(runs)[0]
    assert "load=?" in format_status(runs)


def test_diario_que_no_se_puede_escribir_no_detiene_nada(work_dir):
    (work_dir / "reports").write_text("esto es un archivo, no una carpeta")
    with track("r1", "load") as info:
        info["rows"] = 1


def test_alerta_si_el_origen_trae_menos_filas():
    assert find_alerts([make_run(100), make_run(95)]) == []
    assert "filas" in find_alerts([make_run(100), make_run(80)])[0]


def test_alerta_si_tarda_mucho_mas_de_lo_normal():
    assert find_alerts([make_run()] * 2 + [make_run(seconds=99)]) == []  # poca historia
    assert "tardó" in find_alerts([make_run()] * 5 + [make_run(seconds=99)])[0]


def test_cada_linea_es_json_valido(work_dir):
    with pytest.raises(ValueError), track("r1", "gold"):
        raise ValueError('comillas " y\nsaltos de línea')
    lines = (work_dir / "reports" / JOURNAL).read_text(encoding="utf-8").splitlines()
    assert [json.loads(x)["status"] for x in lines] == ["running", "failed"]
