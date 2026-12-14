"""Extracción: lee los CSV de Olist, valida su estructura y los guarda en Parquet (capa bronze).

Decisiones de diseño:
- Se lee con el esquema del contrato, no con inferencia de tipos.
  Así un código postal como "01310" no pierde el cero inicial, y un cambio
  en el origen se detecta en vez de pasar en silencio.
- Cada archivo se identifica por su hash SHA-256. Si el archivo no cambió desde la última
  corrida, no se vuelve a procesar (idempotencia).
- Cada fila lleva metadatos de linaje: lote, archivo de origen, hash y momento de carga.
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from olist_etl.contracts import CONTRACTS, TableContract
from olist_etl.logging_setup import log

logger = logging.getLogger(__name__)

MANIFEST_NAME = "_manifest.json"


class SchemaMismatchError(Exception):
    """El archivo de origen no trae las columnas que exige el contrato."""


@dataclass
class ExtractResult:
    table: str
    status: str  # "loaded" | "skipped"
    rows: int
    sha256: str
    batch_id: str
    output_path: str


def file_sha256(path: Path, chunk_size: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def read_header(path: Path) -> list[str]:
    # utf-8-sig elimina el BOM que trae product_category_name_translation.csv
    with path.open("r", encoding="utf-8-sig") as fh:
        first_line = fh.readline().strip()
    return [col.strip().strip('"') for col in first_line.split(",")]


def validate_header(contract: TableContract, path: Path) -> None:
    found = read_header(path)
    expected = list(contract.schema)
    missing = [c for c in expected if c not in found]
    extra = [c for c in found if c not in expected]
    if missing:
        raise SchemaMismatchError(f"{contract.name}: faltan columnas {missing}")
    if extra:
        log(
            logger,
            "columnas nuevas en origen, se ignoran",
            logging.WARNING,
            table=contract.name,
            extra_columns=extra,
        )


def read_table(contract: TableContract, path: Path) -> pl.DataFrame:
    validate_header(contract, path)
    df = pl.read_csv(
        path,
        schema_overrides=contract.schema,
        encoding="utf8-lossy",
        null_values=[""],
        quote_char='"',
    )
    # Normaliza el nombre de la primera columna por si el BOM quedó pegado.
    df = df.rename({c: c.lstrip("﻿") for c in df.columns})
    return df.select(list(contract.schema))


def load_manifest(bronze_dir: Path) -> dict:
    path = bronze_dir / MANIFEST_NAME
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def save_manifest(bronze_dir: Path, manifest: dict) -> None:
    (bronze_dir / MANIFEST_NAME).write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )


def extract_table(
    contract: TableContract,
    raw_dir: Path,
    bronze_dir: Path,
    batch_id: str,
    manifest: dict,
    force: bool = False,
) -> ExtractResult:
    src = raw_dir / contract.file_name
    if not src.exists():
        raise FileNotFoundError(
            f"No se encontró {src}. Descarga el dataset de Kaggle en {raw_dir}."
        )

    sha = file_sha256(src)
    out = bronze_dir / f"{contract.name}.parquet"
    previous = manifest.get(contract.name)

    if not force and previous and previous["sha256"] == sha and out.exists():
        log(logger, "sin cambios, se omite", table=contract.name)
        return ExtractResult(
            contract.name, "skipped", previous["rows"], sha, previous["batch_id"], str(out)
        )

    df = read_table(contract, src).with_columns(
        pl.lit(batch_id).alias("_batch_id"),
        pl.lit(contract.file_name).alias("_source_file"),
        pl.lit(sha).alias("_source_sha256"),
        pl.lit(datetime.now(UTC)).alias("_ingested_at"),
    )

    # Escritura atómica: se escribe a un temporal y luego se reemplaza.
    tmp = out.with_suffix(".parquet.tmp")
    df.write_parquet(tmp, compression="zstd")
    tmp.replace(out)

    manifest[contract.name] = {
        "sha256": sha,
        "rows": df.height,
        "batch_id": batch_id,
        "loaded_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    log(logger, "tabla extraída", table=contract.name, rows=df.height)
    return ExtractResult(contract.name, "loaded", df.height, sha, batch_id, str(out))


def run_extract(raw_dir: Path, bronze_dir: Path, force: bool = False) -> list[ExtractResult]:
    bronze_dir.mkdir(parents=True, exist_ok=True)
    batch_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    manifest = load_manifest(bronze_dir)
    results = [
        extract_table(c, raw_dir, bronze_dir, batch_id, manifest, force) for c in CONTRACTS.values()
    ]
    save_manifest(bronze_dir, manifest)
    log(logger, "extracción terminada", batch_id=batch_id, results=[asdict(r) for r in results])
    return results
