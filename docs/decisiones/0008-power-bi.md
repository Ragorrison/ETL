# 8. Power BI para el reporte, guardado como proyecto

## Contexto

La primera versión del tablero fue en Streamlit. Funcionaba, pero obligaba a mantener una aplicación web, y quien mantiene el proyecto trabaja con Power BI.

## Decisión

Reporte en Power BI guardado como `.pbip` (archivos de texto). Las métricas se apoyan en las vistas de `sql/views.sql`.

## Alternativas descartadas

- **Streamlit**: solo Python, pero es código de interfaz por mantener.
- **Archivo `.pbix`**: abre con los datos incluidos, pero es binario y Git no puede mostrar qué cambió.

## Consecuencias

Cada cambio de una medida se puede revisar en Git. Al abrirlo por primera vez no trae datos y hay que actualizarlo.
