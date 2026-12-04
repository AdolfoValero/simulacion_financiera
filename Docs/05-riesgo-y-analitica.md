# 5. Riesgo, PLD/AML y análisis

## Propósito

Producir variables de riesgo sintéticas y explorar métodos analíticos sobre clientes, productos, historiales y relaciones geográficas.

## Variables identificadas

En la generación R aparecen probabilidad de fraude, score PLD, indicador PEP, cuenta concentradora, robo de identidad, mora, alerta de estructuración, anomalía IP/geográfica y flujo de entrada/salida. Se genera además un contacto frecuente para ensayos de redes.

`SparkStreamDataOnWait.ipynb` define esquemas con campos de clientes e historial y metadatos de ingesta. `scripts/python/HDBSCAN.py` aplica HDBSCAN a una matriz CSV y agrega etiquetas micro/macro-cluster. Hay también prototipos Python relacionados con scoring y generación de historia.

## Interpretación

Las alertas actuales son generadas por reglas aleatorias/sintéticas y correlaciones definidas en código. No constituyen evidencia de actividad ilícita ni un modelo validado. El dataset IBM AML/FT se menciona como referencia conceptual del objetivo; no se encontró un pipeline que reproduzca sus transacciones, etiquetas o metodología.

## Qué falta para una simulación AML/FT evaluable

- Modelo explícito de eventos: cuentas, ordenantes, beneficiarios, canal, importe, moneda, tiempo, ubicación y estado.
- Tipologías bien definidas y escenarios generadores con ground truth por evento y cliente.
- Grafos de transferencias con patrones de capas, dispersión, concentración, ciclos y mulas.
- Separación entre variables de entrada, etiquetas y reglas para evitar fuga de información.
- Métricas de evaluación, partición temporal, baselines, calibración y análisis de falsos positivos.
- Registro de versión de reglas, parámetros, semilla y corrida para poder reproducir resultados.

## Limitaciones de implementación

`HDBSCAN.py` supone una matriz concreta en `/home/data/processed/MatrizHibrida.csv`; no valida escalado, columnas, valores faltantes ni separación de variables. Las herramientas PyTorch/SciPy se describen en el README, pero esta revisión no confirma un pipeline entrenable y reproducible completo.
