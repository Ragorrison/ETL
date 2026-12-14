# 3. Guardar la historia de las dimensiones (SCD tipo 2)

## Contexto

Un cliente puede mudarse. Si solo se guarda la última dirección, sus compras viejas aparecen en la ciudad nueva: pasaba en 272 pedidos, 43 de ellos con otro estado.

## Decisión

Guardar una fila por versión, con `valid_from` y `valid_to`, y una llave propia (`customer_sk`). Cada hecho apunta a la versión vigente el día de la compra. La historia de los clientes se reconstruye desde sus pedidos.

## Alternativas descartadas

- **Sobrescribir (tipo 1)**: más simple, pero cambia el pasado. Se usa solo en atributos sin valor histórico.
- **Copiar la dirección en cada pedido**: funciona para esta pregunta, pero repite datos y no sirve para otras tablas.

## Consecuencias

Los reportes del pasado no cambian. La carga es más compleja, y contar clientes exige usar `customer_unique_id` y no contar filas.
