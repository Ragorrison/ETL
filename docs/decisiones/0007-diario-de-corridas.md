# 7. Diario de corridas en un archivo

## Contexto

`etl_load_log` solo conserva las cargas que terminaron bien. Un fallo no dejaba rastro.

## Decisión

Escribir en `data/reports/runs.jsonl` una línea al empezar y otra al terminar cada etapa. El comando `status` lo resume y sale con código 1 si hay alertas.

## Alternativas descartadas

- **Otra tabla en PostgreSQL**: no sirve justo cuando PostgreSQL está caído.
- **Prometheus y Grafana**: lo normal con servicios encendidos todo el día; demasiado para un proceso que corre medio minuto.

## Consecuencias

Funciona sin instalar nada y sobrevive a los fallos. Es un archivo local: con varias máquinas haría falta un lugar central.
