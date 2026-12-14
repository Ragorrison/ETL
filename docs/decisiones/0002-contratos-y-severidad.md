# 2. Contratos de datos con dos niveles de severidad

## Contexto

Un CSV no avisa si cambia una columna o llega un valor imposible. Y los datos reales traen defectos conocidos que no se pueden arreglar en el origen.

## Decisión

Declarar tipos, llaves y reglas en `contracts.py`. Violar el contrato es un **error** y detiene el pipeline. Un defecto conocido es una **advertencia**: se reporta y se trata en silver.

## Alternativas descartadas

- **Inferir los tipos**: convierte el código postal `01310` en `1310`.
- **Detener todo ante cualquier defecto**: el pipeline nunca correría con estos datos.
- **Great Expectations u otra librería**: más completa, pero demasiada configuración para 9 tablas.

## Consecuencias

Nada malo entra en silencio. Hay que mantener los contratos a mano cuando el origen cambie.
