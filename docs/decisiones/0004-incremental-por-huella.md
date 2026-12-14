# 4. Detectar cambios con huellas y no con fechas

## Contexto

Un pedido de junio se entrega en julio y recibe su reseña en agosto. El origen no trae una fecha de última modificación.

## Decisión

Calcular un md5 del contenido de cada pedido y procesar solo los nuevos o distintos. Las huellas de la carga se guardan en la misma transacción que los datos.

## Alternativas descartadas

- **Filtrar por fecha de compra**: pierde las entregas y reseñas que llegan después.
- **Recargar siempre todo**: correcto y simple, pero no escala.
- **CDC** (leer el registro de cambios de la base de origen): ideal, pero aquí el origen son archivos.

## Consecuencias

El resultado es igual, fila por fila, al de una carga completa. Hay que leer el origen entero para calcular las huellas.
