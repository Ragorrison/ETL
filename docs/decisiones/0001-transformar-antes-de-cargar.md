# 1. Transformar en Python antes de cargar (ETL)

## Contexto

Los datos son 9 CSV, 126 MB y 1,55 millones de filas. Caben en la memoria de un portátil.

## Decisión

Limpiar y modelar con Polars, guardar cada capa en Parquet (bronze, silver, gold) y cargar a PostgreSQL solo el resultado.

## Alternativas descartadas

- **ELT con dbt** (cargar crudo y transformar con SQL): es lo habitual con almacenes en la nube. Está resuelto así en el proyecto hermano `ELT_OLIST`.
- **pandas**: más conocido, pero más lento y con tipos menos estrictos.
- **Spark**: pensado para datos que no caben en una máquina; aquí solo agregaría complejidad.

## Consecuencias

Cada capa se puede abrir y revisar sin base de datos, y las transformaciones se prueban como funciones normales. A cambio, si los datos crecieran más allá de la memoria habría que cambiar de motor.
