# 6. Prefect para orquestar, sin horario

## Contexto

Hace falta orden entre etapas y reintentos. El dataset es una foto fija, así que no llega nada nuevo cada día.

## Decisión

Cada etapa es una tarea de Prefect que llama a la misma función que la línea de comandos. Solo se reintentan los fallos pasajeros. No se programan corridas.

## Alternativas descartadas

- **Airflow**: el más usado, pero necesita varios servicios encendidos.
- **Programador de tareas de Windows**: sin reintentos por etapa.
- **Reintentar cualquier error**: un error de calidad daría lo mismo tres veces.

## Consecuencias

La lógica no depende de Prefect: `run` funciona sin él. Si algún día llegan datos a diario, solo falta agregar el horario.
