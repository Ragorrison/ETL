"""Configuración del pipeline leída desde variables de entorno o un archivo .env."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="OLIST_", extra="ignore")

    raw_dir: Path = Path("data/raw")
    bronze_dir: Path = Path("data/bronze")
    silver_dir: Path = Path("data/silver")
    gold_dir: Path = Path("data/gold")
    reports_dir: Path = Path("data/reports")
    log_level: str = "INFO"
    # Conexión a PostgreSQL. En producción va en .env, nunca en el código.
    pg_dsn: str = "postgresql://olist:olist@localhost:5432/olist"


@lru_cache
def get_settings() -> Settings:
    return Settings()
