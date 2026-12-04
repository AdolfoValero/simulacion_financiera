# 1. Alcance y mapa del proyecto

## Propósito de la fase

Definir qué representa la simulación, cuáles son sus entidades y cómo se conectan los artefactos existentes. El proyecto busca una población financiera sintética contextualizada en México y una base reproducible para estudiar riesgo y patrones AML/FT.

## Lo que muestran los archivos

- `README.md` declara el uso de R para datos sintéticos, PySpark/Delta Lake para ETL, PyTorch/SciPy para modelos, Python para producción y Kafka para eventos.
- `scripts/r_scripts/` contiene generación de clientes, productos e historiales, además de preparación de datos geográficos.
- `src/r_procs/Reconstruccion CENSO-DENUE.R` trabaja con información censal y económica de INEGI/DENUE.
- `scripts/python/` reúne prototipos de scoring, generación de historial, procesamiento Spark, streaming y clustering.
- `docker-compose.yml` configura la infraestructura de desarrollo, datos y BI.

## Entidades conceptuales observables

- **Cliente:** identificador, demografía, empleo, ubicación aproximada, ingresos, gastos, patrimonio, deuda y scores.
- **Producto financiero:** tipo, monto, plazo, pago, fecha de apertura y probabilidad de mora.
- **Historial mensual:** saldo, pago, mora, plazo remanente, score evolutivo y alertas simuladas.
- **Contexto territorial/económico:** geografía INEGI, actividad SCIAN, índices económicos y celdas H3.
- **Evento de riesgo:** indicadores sintéticos de estructuración, anomalía geográfica y flujo de entrada/salida.

## Límites actuales

No se encontró una especificación formal de requisitos, catálogo versionado de datos, modelo de amenazas, cobertura de pruebas ni definición completa de tipologías AML/FT. Los nombres de campos de riesgo no equivalen a etiquetas verificadas ni a detecciones validadas. El proyecto debe tratarse como prototipo educativo/sintético, no como sistema de cumplimiento financiero operativo.
