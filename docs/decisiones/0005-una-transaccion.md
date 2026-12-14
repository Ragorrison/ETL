# 5. Una sola transacción por carga, y que se pueda repetir

## Contexto

Si la carga se corta a la mitad, un almacén con unas tablas nuevas y otras viejas da cifras falsas.

## Decisión

Subir con `COPY` a tablas temporales, hacer upserts y conciliar los totales dentro de una única transacción. Repetir la carga con los mismos datos no cambia nada.

## Alternativas descartadas

- **Confirmar tabla por tabla**: deja estados a medias.
- **Vaciar y volver a llenar**: pierde la historia de las dimensiones.

## Consecuencias

Reintentar siempre es seguro. Como todo se deshace al fallar, también se pierde lo escrito en `etl_load_log`; eso lo resuelve la decisión 7.
