# 8. Dashboard con Trino, PostgreSQL y Superset

## Objetivo

La arquitectura BI prevista para el proyecto usa Superset como interfaz de dashboards, Trino como motor de consulta y PostgreSQL para los metadatos de Hive Metastore y Superset. Delta Lake sobre MinIO conserva los datos analíticos.

## Arquitectura configurada

```text
R / Spark
   │
   ├── Delta Lake en MinIO (datos detallados y grandes)
   │           │
   │     Hive Metastore ◄──── PostgreSQL (metadatos del catálogo)
   │           │
   │         Trino ───────────────► Superset
   │                                      │
   └──────────────────────────────── PostgreSQL
                                      (metadatos BI)
```

Superset consulta Trino para explorar las tablas Delta registradas en Hive Metastore. PostgreSQL aloja los metadatos del catálogo y de Superset; no reemplaza MinIO/Delta como almacenamiento analítico ni se considera automáticamente el origen de las métricas.

## Estado observado en el repositorio

- `docker-compose.yml` define `trino`, con catálogo Delta conectado a Hive Metastore.
- PostgreSQL se configura como backend para Hive Metastore y como base de metadatos de Superset.
- `bi_superset` es el servicio BI en el Compose y su imagen instala integración SQLAlchemy para Trino.
- El Compose configura Superset para ejecutar migraciones, inicializar metadatos y arrancar el servidor.
- No se encontraron dashboards exportados ni consultas SQL en `scripts/sql`; ese directorio está vacío.

La definición de los servicios está presente, pero esta revisión documental no prueba que el despliegue completo funcione ni que existan dashboards ya preparados.

## Metabase: alternativa descartada

Metabase se probó y no funcionó para este proyecto. Por ello, no es parte del diseño objetivo ni se recomienda completar su integración. Los archivos `entorno_metabase/dockerfile` y `metabase-data/Dockerfile` son restos de ese intento y pueden inducir a error si se interpretan como configuración vigente.

## Modelo de datos recomendado para Superset

Publicar vistas de negocio en Trino sobre Delta, manteniendo los datos detallados en el lake y minimizando la exposición de identificadores:

- `mart_clientes`: conteos y distribución por segmento y territorio.
- `mart_credito_mensual`: originación, saldo, pagos y mora por período y producto.
- `mart_alertas`: conteos de escenarios sintéticos por tipología, severidad y fecha.
- `mart_geografia`: indicadores agregados por entidad, municipio o celda H3.
- Dimensiones como `dim_fecha`, `dim_producto`, `dim_territorio` y `dim_escenario`.

Documentar granularidad, claves, unidades, filtros y definiciones. Aplicar permisos de solo lectura y restringir consultas a datos detallados cuando no sean necesarios.

## Pasos pendientes

1. Verificar el arranque y healthchecks de Trino, Hive Metastore, PostgreSQL y Superset.
2. Confirmar conectividad desde Superset a Trino y registrar el catálogo `delta` como fuente de datos.
3. Revisar que los esquemas y tablas Delta aparezcan en Trino mediante consultas de prueba.
4. Crear vistas SQL para métricas de clientes, crédito, alertas y geografía.
5. Crear datasets, gráficos y dashboards en Superset, con filtros temporales y territoriales.
6. Verificar permisos, persistencia de metadatos, reinicio y visualización con datos sintéticos de prueba.

## Métricas sugeridas

- Clientes y productos activos por período y territorio.
- Saldo, pagos y tasa de mora por producto y segmento.
- Volumen y proporción de eventos sintéticos marcados por escenario.
- Tendencias de alertas y distribución territorial agregada.
- Métricas de evaluación del detector, cuando existan etiquetas ground truth y evaluación temporal.
