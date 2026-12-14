# Imagen del pipeline. Los datos no van dentro: se montan en /app/data.
FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[orchestration]"

# Sin permisos de administrador dentro del contenedor.
RUN useradd --create-home etl && mkdir data && chown etl data
USER etl

ENTRYPOINT ["python", "-m", "olist_etl"]
CMD ["flow", "--load"]
