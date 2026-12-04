# Documentación del proyecto

## Propósito

Este repositorio explora una simulación financiera sintética con contexto económico y geográfico mexicano. El objetivo documentado incluye generar clientes, productos de crédito e historiales, procesarlos y habilitar análisis de riesgo, PLD/AML y visualización. La aspiración es comparable en espíritu a un dataset de investigación AML/FT como IBM AML, pero adaptada al contexto mexicano; no es una reproducción del dataset de IBM ni una plataforma AML/FT completa actualmente.

## Recorrido por fases

Los documentos de cada fase describen artefactos observados y distinguen su estado de implementación; el dashboard de referencia es Superset.

1. [Contexto, alcance y mapa del proyecto](01-alcance-y-mapa.md)
2. [Datos geográficos y económicos mexicanos](02-datos-mexico-y-geografia.md)
3. [Generación de clientes sintéticos](03-clientes-sinteticos.md)
4. [Productos, cuentas e historial financiero](04-productos-y-historial.md)
5. [Riesgo, PLD/AML y análisis](05-riesgo-y-analitica.md)
6. [Ingesta, almacenamiento y procesamiento](06-plataforma-de-datos.md)
7. [Inferencia y publicación de resultados](07-inferencia-y-produccion.md)
8. [Dashboard con Trino, PostgreSQL y Superset](08-dashboard-trino-postgres-superset.md)

## Convención para interpretar el estado

Los documentos distinguen entre **implementado en archivos**, **configurado en Docker** y **objetivo/diseño**. La presencia de un script o servicio en el repositorio no confirma que el flujo se ejecute correctamente de principio a fin. Se omitieron datasets, archivos pesados y resultados binarios durante esta revisión.

## Estado breve

- R concentra la construcción de marcos geográficos y la generación sintética.
- Python y PySpark contienen prototipos de scoring, streaming, Delta Lake y clustering.
- La arquitectura de BI prevista y configurada en el Compose principal es Superset con Trino y PostgreSQL.
- Metabase se probó como alternativa, no funcionó y queda descartado; sus Dockerfiles residuales no representan la arquitectura del proyecto.
- Trino está configurado para consultar Delta Lake mediante Hive Metastore; PostgreSQL aloja metadatos y no es actualmente la capa de resultados analíticos.
- La carpeta `scripts/sql` está vacía y `tests/` no contiene pruebas automatizadas.

## Arquitectura objetivo resumida

```text
Datos mexicanos de referencia
          │
          ▼
R: marcos, atributos geo-económicos y entidades sintéticas
          │
          ▼
Kafka (opcional para eventos) → Spark/PySpark → Delta Lake en MinIO
                                             │
                                      Hive Metastore
                                             │
                                             ▼
                                      Trino (consulta)
                                             │
                                             ▼
                                        Superset

PostgreSQL: metadatos de Hive y Superset. Delta/MinIO conserva los datos
analíticos; Trino consulta el catálogo Delta.
```

La arquitectura basada en Superset está representada en el Compose principal. PostgreSQL se usa para metadatos de Hive Metastore y Superset, mientras que el almacenamiento analítico está en Delta Lake/MinIO y se consulta mediante Trino.
