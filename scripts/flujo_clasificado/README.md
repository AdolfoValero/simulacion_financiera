# Scripts clasificados por fase del flujo

Esta carpeta contiene copias de scripts Python y R encontrados en `scripts/` y `src/r_procs/`. Los originales no se modificaron ni movieron. La clasificación refleja la función predominante observada en el código; algunos scripts cubren más de una fase o son prototipos.

## 01. Contexto mexicano

| Copia clasificada | Archivo original | Función principal |
|---|---|---|
| `01_contexto_mexicano/Reconstruccion_Censo_Denue_Indices_Economicos.R` | `src/r_procs/Reconstruccion CENSO-DENUE.R` | Integra DENUE y Censo Económico, reconstruye jerarquías, estima/distribuye variables y calcula índices económicos/espaciales. También prepara una matriz híbrida para clustering. |
| `01_contexto_mexicano/Preparacion_Geoestadistica_INEGI.R` | `scripts/r_scripts/Format_carto.R` | Prepara geometrías de AGEB/localidades rurales, cruza información censal y escribe GPKG/Parquet. |

## 02. Marcos sintéticos

| Copia clasificada | Archivo original | Función principal |
|---|---|---|
| `02_marcos_sinteticos/Construccion_Marcos_Vivienda_Hogar_Persona.R` | `scripts/r_scripts/MAestro de cuentas.R` | Construye marcos espaciales de viviendas, hogares y personas potenciales a partir de manzanas censales. |

## 03. Clientes y crédito

| Copia clasificada | Archivo original | Función principal |
|---|---|---|
| `03_clientes_y_credito/Generacion_Clientes_Credito_Historial_Parquet.R` | `scripts/r_scripts/Generación de clientes.R` | Genera perfiles sintéticos, productos y evolución mensual de crédito; persiste Clientes e Historial en Parquet. |
| `03_clientes_y_credito/Generacion_Clientes_Credito_Historial_Kafka.R` | `scripts/r_scripts/05 - Generación de clientes.R` | Genera clientes, productos, historial y alertas sintéticas; envía lotes a Kafka. Incluye preparación/uso de índices geo-económicos. |
| `03_clientes_y_credito/Funciones_Generacion_Clientes_e_Historial.py` | `scripts/python/Gene_hist.py` | Funciones Spark para crear lotes de clientes, historiales y cálculos auxiliares. Se usa como módulo; depende de datos y paquetes externos. |

## 04. Ingesta y data lake

| Copia clasificada | Archivo original | Función principal |
|---|---|---|
| `04_ingesta_y_datalake/Generacion_Lotes_y_Persistencia_Delta.py` | `scripts/python/DeltaLake.py` | Orquesta generación distribuida de lotes y persistencia/operaciones Delta Lake; importa `Gene_hist.py`. Contiene rutas locales que requieren configuración. |
| `04_ingesta_y_datalake/Particionado_Personas_Viviendas_Parquet.R` | `scripts/r_scripts/04 - Delta-Lake de personas y viviendas.R` | Recorre entidades y consolida datasets de personas y viviendas en Parquet particionado. |
| `04_ingesta_y_datalake/Ingesta_Streaming_Socket_a_Delta.py` | `scripts/python/OnWait.py` | Prototipo Structured Streaming que lee JSON desde sockets y escribe tablas Delta de clientes e historial. Es distinto de la ingesta Kafka. |

## 05. Análisis y scoring

| Copia clasificada | Archivo original | Función principal |
|---|---|---|
| `05_analisis_y_scoring/Perfilamiento_Clientes_y_Scoring_Spark.py` | `scripts/python/FakeBaseScoring.py` | Calcula estadísticas de historiales y perfiles; ensaya clustering K-Means y variables agregadas por H3. Prototipo, requiere revisar esquemas y pipeline. |
| `05_analisis_y_scoring/Clusterizacion_HDBSCAN.py` | `scripts/python/HDBSCAN.py` | Aplica HDBSCAN a una matriz de características y guarda etiquetas micro/macro en Parquet. |

## 90. Prototipos no integrados o de propósito general

| Copia clasificada | Archivo original | Función principal y motivo |
|---|---|---|
| `90_prototipos/Prototipo_Generacion_Historial_Incompleto.py` | `scripts/python/basura.py` | Ensayos de generación de historiales con Pandas/Spark; contiene referencias a variables no definidas y rutas locales, por lo que no se presenta como flujo ejecutable. |
| `90_prototipos/Demo_Spark_Conteo_Archivos_Texto.py` | `scripts/python/main.py` | Demo genérica de Spark que cuenta archivos de texto; no implementa la simulación financiera. |
| `90_prototipos/Demo_Datos_Fraude_y_Clasificacion.py` | `scripts/python/main00.py` | Ensaya datos Faker y clasificación logística con datasets/rutas de ejemplo; separado del flujo principal. |

## Exclusiones

- Se excluyeron notebooks `.ipynb`, archivos bajo `.ipynb_checkpoints`, configuraciones, fuentes C++ y artefactos de datos. No se copiaron datasets ni archivos pesados.
- La clasificación no implica que el flujo sea reproducible o validado. Las rutas absolutas, las dependencias, los esquemas de entrada y las semillas aleatorias necesitan configuración/validación.
- `05 - Generación de clientes.R` mezcla generación y transporte; está clasificado donde se encuentra su flujo de publicación Kafka. `Reconstruccion CENSO-DENUE.R` también produce características para análisis, por eso su fase principal es la preparación del contexto mexicano.
