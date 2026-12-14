# ETL_OLIST

![Reporte de Power BI: ventas](docs/powerbi-ventas.png)

Pipeline ETL en Python sobre el dataset público [Brazilian E-Commerce by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce): unos 100 mil pedidos reales (2016-2018) repartidos en 9 tablas relacionadas.

En este proyecto la transformación ocurre **en Python (Polars) antes de cargar** al almacén. El proyecto hermano `ELT_OLIST` resuelve el mismo problema al revés: carga los datos crudos y transforma dentro del motor con dbt.

## Arquitectura

```
CSV Kaggle ─► [Extract] ─► bronze ─► [Quality] ─► [Transform] ─► silver ─► [Gold] ─► gold ─► [Load] ─► PostgreSQL
 data/raw     contratos    Parquet    reglas        limpieza       Parquet   estrella  Parquet   upserts     olist_dw
              SHA-256      + linaje   reporte JSON  y tipado                 + concil.           SCD tipo 2
```

| Fase | Módulo | Qué garantiza |
|---|---|---|
| 1. Extracción y calidad | `extract.py`, `contracts.py`, `quality.py` | Nada entra sin cumplir su contrato |
| 2. Silver | `transform.py` | Datos limpios y tipados, mismo grano del origen |
| 3. Gold y carga | `gold.py`, `load.py`, `sql/schema.sql` | Modelo estrella conciliado, carga idempotente con historia |
| 4. Orquestación e incremental | `flow.py`, `incremental.py`, `simulate.py` | Los fallos pasajeros se reintentan; solo se procesan los pedidos que cambiaron |
| 5. Analítica | `sql/views.sql`, `powerbi/Olist.pbip` | Una sola definición de cada métrica, para todas las herramientas |
| 6. Operación | `monitor.py`, `Dockerfile`, [`docs/decisiones`](docs/decisiones/README.md) | Corre igual en cualquier equipo y cada fallo deja rastro |

## Modelo de origen

| Tabla | Grano (llave) | Notas |
|---|---|---|
| orders | order_id | 5 fechas del ciclo del pedido |
| order_items | order_id + order_item_id | precio y flete por ítem |
| order_payments | order_id + payment_sequential | un pedido puede pagarse con varios medios |
| order_reviews | review_id + order_id | review_id se repite en el origen |
| customers | customer_id | `customer_unique_id` identifica a la persona real |
| products | product_id | columnas con "lenght" mal escrito en el origen |
| sellers | seller_id | |
| geolocation | sin llave confiable | muchas filas repetidas por código postal |
| category_translation | product_category_name | trae BOM y le faltan categorías |

## Cómo ejecutarlo (Windows / PowerShell)

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
copy .env.example .env

# 1. Descarga el zip de Kaggle y descomprime los 9 CSV en data\raw\
# 2. Levanta PostgreSQL (crea también la base olist_test para las pruebas)
docker compose up -d

python -m olist_etl run --load    # extract + quality + transform + gold + load

# Pruebas (las de PostgreSQL se omiten si no defines la variable)
$env:OLIST_TEST_PG_DSN = "postgresql://olist:olist@localhost:5432/olist_test"
pytest -q
```

Comandos: `extract [--force]`, `quality`, `transform`, `gold [--force]`, `load [--force]`, `run [--force] [--load]`, `flow [--force] [--load]` (igual que `run`, con Prefect), `status [--last N]`, `simulate --until AAAA-MM-DD`.

### Todo dentro de Docker

Sin instalar Python: solo Docker y los 9 CSV en `data/raw`.

```powershell
docker compose run --rm --build etl    # levanta PostgreSQL y corre el pipeline completo
docker compose run --rm etl status     # cualquier otro comando
```

### Reporte en Power BI

[`powerbi/Olist.pbip`](powerbi/Olist.pbip) tiene tres páginas: ventas, [entregas](docs/powerbi-entregas.png) y [clientes](docs/powerbi-clientes.png). Está guardado como proyecto de Power BI, es decir, en archivos de texto, así que cada cambio del modelo o de las medidas se ve en Git.

1. Carga el almacén, que también crea las vistas que usa el reporte: `python -m olist_etl flow --load`
2. Abre `powerbi/Olist.pbip` con Power BI Desktop. Sale el aviso de que las tablas no tienen datos: es normal, el repositorio no los incluye.
3. Pulsa **Actualizar** (Refresh). La primera vez pide credenciales: elige **Base de datos**, usuario `olist` y contraseña `olist`. Si avisa de que la conexión no está cifrada, acepta: la base está en tu propio equipo.

Si aparece "A cyclic reference was encountered during evaluation", cierra el mensaje y vuelve a actualizar. Ocurre a veces, no deja datos a medias y las consultas no tienen ningún ciclo.

| Tabla | Origen | Una fila es |
|---|---|---|
| Pedidos | `v_orders` | un pedido (aquí están las medidas de ventas y entregas) |
| Items | `fact_order_items` | un ítem de un pedido |
| Productos | `dim_product` | un producto |
| Calendario | `dim_date` | un día |
| Clientes | `v_rfm` | un cliente con su segmento |
| Cohortes | `v_cohorts` | un grupo de clientes en un mes (sin relación con las demás) |

Para usar otro servidor o base, cambia los parámetros `Servidor` y `Base` en **Transformar datos**.

### Verlo paso a paso en un notebook

[`notebooks/pipeline.ipynb`](notebooks/pipeline.ipynb) recorre cada capa con tablas y gráficos, usando las mismas funciones de `src/`.

```powershell
pip install -e ".[dev,notebook]"
code notebooks\pipeline.ipynb    # elige el kernel de .venv y pulsa "Run All"
```

## Decisiones de diseño

- **Contratos de datos** (`contracts.py`): tipos, llaves, nulos y llaves foráneas declarados en un solo lugar. No se infieren tipos.
- **Códigos postales como texto** para no perder ceros iniciales.
- **Idempotencia por hash**: si un CSV no cambió, no se reprocesa.
- **Escritura atómica** del Parquet (archivo temporal y reemplazo).
- **Linaje por fila**: `_batch_id`, `_source_file`, `_source_sha256`, `_ingested_at`.
- **Severidad en calidad**: los problemas conocidos del origen son advertencias; las violaciones del contrato son errores y detienen el pipeline (código de salida 1).
- **Logs JSON estructurados** y **CI** en GitHub Actions con lint, formato y pruebas contra un PostgreSQL real.

## Hallazgos de la fase 1 sobre los datos reales

- 9 CSV (126 MB) quedan en 35 MB de Parquet con zstd; 1,55 millones de filas en total.
- Sin errores de contrato: llaves primarias, nulos, fechas y llaves foráneas en orden.
- Advertencias que se tratan en silver:
  - geolocation: 280.009 filas repetidas exactas (sobre 1.000.163).
  - order_payments: 2 pagos con tarjeta y 0 cuotas, y 3 pagos con tipo `not_defined`.
  - products: 2 categorías sin traducción (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`).
  - order_reviews: 814 `review_id` repetidos en pedidos distintos.
- Segunda corrida sin cambios en los CSV: las 9 tablas se omiten (idempotencia comprobada).

## Fase 2: capa silver

`transform.py` deja cada tabla limpia y tipada, con el mismo grano del origen:

| Problema en bronze | Tratamiento en silver |
|---|---|
| Fechas como texto | `Datetime`; se agregan `delivery_days`, `estimated_delivery_days`, `approval_hours` e `is_late` |
| Secuencias de fechas imposibles | Se marcan con `has_date_inconsistency` (no se borran) |
| Pagos con 0 cuotas | Pasan a 1 cuota y se marcan con `installments_fixed` |
| Columnas `lenght` mal escritas | Se renombran a `length` |
| 2 categorías sin traducción | Traducción manual documentada (`is_manual = true`) |
| Productos sin categoría | `sem_categoria` / `unknown` |
| Ciudades con tildes y espacios | Sin tildes, minúsculas y un solo espacio |
| Comentarios con saltos de línea | Texto en una sola línea, `has_comment` |
| Geolocalización repetida | Una coordenada por código postal (mediana de los puntos dentro de Brasil) |

Resultados con los datos reales (1,3 s en total):

- geolocation pasa de 1.000.163 filas a 19.010 códigos postales; se descartan 42 puntos fuera de Brasil.
- 8,11 % de los pedidos entregados llegaron después de la fecha estimada; la mediana de entrega es 10,2 días.
- 23 pedidos tienen fechas en un orden imposible.
- 610 productos no tienen categoría; 2 pagos se corrigieron de 0 a 1 cuota.
- 279 de 99.441 clientes tienen un código postal sin coordenada en geolocation.

## Fase 3: modelo estrella y carga a PostgreSQL

### Modelo

```
                 dim_date
                    │
dim_customer ── fact_orders            (grano: un pedido)
     │
     └──────── fact_order_items ── dim_product   (grano: un ítem de un pedido)
                    │
                dim_seller
```

- **dim_customer** usa `customer_unique_id` (la persona). Olist crea un `customer_id` nuevo en cada pedido, así que usarlo como cliente inflaría la base de clientes de 96.096 a 99.441. Tiene 96.355 filas porque 252 personas compraron desde más de una dirección y cada dirección es una versión.
- **fact_orders** resume por pedido: ítems, valor, flete, pagos, medio de pago principal, última reseña, tiempos de entrega, atraso y banderas de calidad (`has_payment_mismatch`, `has_date_inconsistency`).
- **Conciliación silver vs gold** (`gold.reconcile`): mismo número de pedidos, ítems y personas; mismas ventas y pagos al centavo; ninguna llave huérfana. Si algo no cuadra, el pipeline se detiene.

### Carga (`load.py`)

- **Una sola transacción por corrida**: si algo falla, el almacén queda como estaba.
- **COPY a tablas temporales de staging** con los mismos tipos del destino.
- **SCD tipo 2** en clientes, vendedores y productos, con dos tipos de atributo:
  - tipo 2 (dirección, categoría, medidas): un cambio cierra la versión actual y crea otra;
  - tipo 1 (número de pedidos, fotos del anuncio): se actualiza sin crear historia.
- **De dónde sale la historia**: cada pedido de Olist trae la dirección de esa compra, así que las versiones de un cliente se reconstruyen desde sus pedidos y valen desde la fecha de compra. De vendedores y productos el origen no dice cuándo cambiaron, y la versión nueva vale desde la carga.
- **Join "point in time"**: cada hecho apunta a la versión de la dimensión que estaba vigente en la fecha de compra. Si un cliente se muda, sus pedidos viejos conservan la dirección vieja.
- **Upserts en hechos** (`ON CONFLICT DO UPDATE`) que solo reescriben filas cuyo `row_hash` cambió.
- **Conciliación gold vs almacén** al final de cada carga y registro en `etl_load_log`.

### Resultados con los datos reales

| Tabla | Filas |
|---|---|
| fact_order_items | 112.650 |
| fact_orders | 99.441 |
| dim_customer | 96.355 |
| dim_product | 32.951 |
| dim_seller | 3.095 |
| dim_date | 800 |

- Gold se construye en 1 s; la primera carga a PostgreSQL tarda unos 12 s.
- **Segunda carga con los mismos datos: 0 inserciones, 0 actualizaciones** (idempotencia comprobada).
- Los 99.441 pedidos apuntan a la misma dirección que traen en el origen. Guardar solo la última dirección de cada cliente dejaba 272 pedidos con una equivocada, 43 de ellos en otro estado.

Primeras consultas sobre el almacén (todos los pedidos, incluidos los cancelados):

- Ventas por año: 2016 R$ 49.786 · 2017 R$ 6,16 M · 2018 R$ 7,39 M.
- Categorías con más ventas: health_beauty, watches_gifts y bed_bath_table.
- Los pedidos que llegan tarde tienen una reseña promedio de **2,57**, contra **4,29** de los que llegan a tiempo.
- Roraima (RR) es el estado con entregas más lentas: 29,4 días en promedio.
- 1.022 pedidos tienen una diferencia de más de R$ 1 entre lo pagado y lo cobrado (marcados con `has_payment_mismatch`).

## Fase 4: orquestación y cargas incrementales

### Flujo de Prefect

`flow.py` ejecuta las mismas etapas que `run`, cada una como una tarea de Prefect:

```powershell
python -m olist_etl flow --load
```

| Tarea | Reintentos | Espera |
|---|---|---|
| extract, quality, transform, gold | 2 | 5 y 15 s |
| load | 3 | 5, 15 y 45 s |

- **Solo se reintentan fallos pasajeros**: archivo bloqueado por otro programa, PostgreSQL caído, deadlock. Los errores de contrato, calidad o conciliación detienen el flujo al primer intento.
- **La conexión a PostgreSQL no es un parámetro del flujo**, porque Prefect guarda y muestra los parámetros.
- Sin configuración extra, Prefect usa un servidor temporal. Para ver las corridas en el navegador (http://127.0.0.1:4200), deja `prefect server start` abierto en otra terminal y define `$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"` antes de correr el flujo.

### Cargas incrementales

Filtrar por fecha de compra no alcanza: un pedido de junio se entrega en julio y recibe su reseña en agosto. Por eso cada pedido tiene una **huella** (md5 de su contenido) y se procesa si es nueva o cambió.

- **Gold y la carga guardan sus huellas por separado**, y solo al terminar bien. Las de la carga (`etl_order_state`) se escriben en la misma transacción que los datos: si la carga falla, la corrida siguiente retoma los mismos pedidos.
- **Los hechos son incrementales; silver y las dimensiones se calculan completos**, porque son rápidos y las dimensiones dependen de todo el historial.
- **Un pedido que deja de venir no se borra**: se conserva, se marca con `missing_since` y se avisa en el log.
- **`--force` reprocesa todo.** Si cambia el código de `gold.py`, los hechos de gold se recalculan solos.

El dataset es una foto fija, así que `simulate` genera los CSV como se veían en una fecha. Para probarlo sin tocar los datos reales, en una ventana nueva de PowerShell con `.venv` activado:

```powershell
docker exec etl-olist-postgres createdb -U olist olist_sim    # solo la primera vez

$env:OLIST_RAW_DIR = "data/sim/raw"
$env:OLIST_BRONZE_DIR = "data/sim/bronze"
$env:OLIST_SILVER_DIR = "data/sim/silver"
$env:OLIST_GOLD_DIR = "data/sim/gold"
$env:OLIST_REPORTS_DIR = "data/sim/reports"
$env:OLIST_PG_DSN = "postgresql://olist:olist@localhost:5432/olist_sim"
$env:OLIST_LOG_LEVEL = "WARNING"

foreach ($corte in "2018-06-30", "2018-07-31", "2018-08-31") {
    python -m olist_etl simulate --until $corte
    python -m olist_etl run --load
}
```

Al terminar, cierra esa ventana para volver a los datos reales.

Resultados con los datos reales, en cortes sucesivos:

| Corte | Pedidos subidos | Nuevos | Actualizados |
|---|---|---|---|
| 2017-12-31 | 45.430 | 45.430 | 0 |
| 2018-06-30 | 44.439 | 41.187 | 3.252 |
| 2018-07-31 | 8.788 | 6.292 | 2.496 |
| 2018-08-31 | 9.500 | 6.512 | 2.988 |
| 2018-12-31 | 736 | 20 | 716 |
| Repetir sin cambios | 0 | 0 | 0 |

Los hechos y el historial de direcciones quedan **iguales, fila por fila, a los de una sola carga completa**.

## Fase 5: analítica

### Vistas (`sql/views.sql`)

Se actualizan en cada carga. Una **venta** es un ítem de un pedido que no se canceló ni quedó sin stock, sin contar el flete.

| Vista | Qué responde |
|---|---|
| `v_orders` | Un pedido por fila con su estado, región y si cuenta como venta |
| `v_sales`, `v_category_sales` | Ventas y pedidos por mes, lugar y categoría |
| `v_deliveries` | Entregas a tiempo y tarde, días de entrega y reseñas |
| `v_cohorts` | Cuántas personas vuelven a comprar N meses después |
| `v_rfm` | Segmento de cada cliente según recencia, frecuencia y monto |

Las vistas con mes y lugar solo traen cantidades sumables. Los promedios y porcentajes se calculan después de filtrar, porque promediar promedios da resultados incorrectos.

La frecuencia del RFM no se divide en quintiles como es habitual: el 97 % de los clientes compró una sola vez.

### Resultados con los datos reales

- **Ventas:** R$ 13,49 M en 98.199 pedidos, con un ticket promedio de R$ 137,42.
- **Recompra:** solo el 3,0 % de los 94.983 clientes compró más de una vez.
- **Entregas:** el 8,1 % llegó tarde. El Nordeste es la región con más atrasos (14,3 %), el doble que el Sur (7,1 %).
- **Peor mes** (entre enero de 2017 y agosto de 2018): el 21 % de los pedidos comprados en marzo de 2018 llegó tarde.
- **Clientes por recuperar:** quienes compraron una vez, gastaron mucho y llevan más de 6 meses sin volver son el 22,5 % de los clientes y el 42,2 % de las ventas.

## Fase 6: operación

### Observabilidad

Cada corrida deja su rastro en `data/reports/runs.jsonl`, también cuando falla. `status` lo resume. Esta es una prueba con PostgreSQL apagado:

```
corrida                 estado     segundos  reintentos  etapas
20261214T163209-c4886d  ok             16.9           0  extract=2.2s quality=0.6s transform=2.3s gold=1.7s load=10.1s
20261214T163239-daa4bc  ok              7.5           0  extract=0.8s quality=0.7s transform=2.2s gold=1.6s load=2.2s
20261214T163600-8a187b  failed         10.9           3  extract=1.2s quality=0.8s transform=2.4s gold=1.9s load=4.7s

ALERTA  load falló: OperationalError: failed to resolve host ...
```

Avisa, y sale con código 1, si la última corrida:

- falló o se cortó a la mitad;
- leyó más de un 10 % menos filas que la anterior;
- tardó más del triple de lo normal (a partir de 5 corridas comparables).

El `run_id` es el mismo en el diario y en `etl_load_log`, así que se puede ir de una corrida a lo que cambió en cada tabla. Los segundos no incluyen la espera entre reintentos.

### Decisiones

[`docs/decisiones`](docs/decisiones/README.md) explica por qué el proyecto es así: qué se eligió, qué se descartó y qué cuesta cada decisión.

## Hoja de ruta

- [x] Fase 1: extracción, contratos, calidad, pruebas y CI
- [x] Fase 2: capa silver (tipado de fechas, limpieza, deduplicación, geolocalización por código postal)
- [x] Fase 3: modelo estrella en gold y carga a PostgreSQL con upserts y SCD tipo 2
- [x] Fase 4: orquestación con Prefect, reintentos y cargas incrementales
- [x] Fase 5: analítica (GMV, ticket promedio, cohortes, RFM, cumplimiento de entregas) y reporte en Power BI
- [x] Fase 6: Docker, observabilidad y documentación de decisiones (ADR)
