# 6. Ingesta, almacenamiento y procesamiento

## Propósito

Orquestar la generación y persistencia de datos, permitir ETL distribuido y servir tablas procesadas a consumidores analíticos.

## Componentes configurados en `docker-compose.yml`

- **RStudio (`r_streaming`):** genera lotes y puede publicar eventos.
- **Kafka:** broker KRaft; los tópicos de ejemplo son `clientes` e `historial_crediticio`.
- **Spark/PySpark:** notebook y procesamiento; Delta Lake está instalado en la imagen configurada.
- **MinIO:** almacenamiento compatible con S3 para el data lake; `minio_init` crea el bucket `datalake`.
- **Hive Metastore + PostgreSQL:** Hive usa PostgreSQL como base de metadatos.
- **Trino:** catálogo Delta configurado para consultar tablas registradas en Hive Metastore.
- **Scheduler SQL:** ejecuta archivos `.sql` bajo `/scripts/sql`, directorio vacío en la revisión.

## Flujo esperado

```text
R → Kafka (eventos) → Spark Structured Streaming → Delta Lake/MinIO
R/Arrow → Parquet particionado ────────────────────┘
                                                  ↓
                                      Hive Metastore → Trino
```

El notebook de streaming configura lectura de Kafka y escritura Delta con checkpoints en S3. `scripts/python/OnWait.py` muestra otro receptor de socket, que es un prototipo distinto y no demuestra conectividad con el flujo Kafka principal.

## Persistencia relacional y BI

PostgreSQL se configura para la base de metadatos de Hive y para Superset. El servicio `bi_superset` es la solución BI definida en el Compose principal y conecta con Trino. Trino consulta el catálogo `delta`; PostgreSQL no es el almacén principal de datos analíticos.

Metabase se probó como alternativa, pero no funcionó y no forma parte de la arquitectura prevista. Los Dockerfiles de `entorno_metabase/` y `metabase-data/` son artefactos residuales, no una guía de despliegue vigente.

## Dependencias y riesgos operativos

- `docker-compose.yml` contiene rutas absolutas `D:/DATOS/...`, por lo que requiere adaptación a cada entorno.
- Hay credenciales de ejemplo escritas directamente en Compose y en la configuración Spark/MinIO; reemplazarlas por secretos/configuración externa antes de compartir o desplegar.
- El almacenamiento Delta en MinIO requiere validar consistencia de endpoint, bucket, catálogo, checkpoints y compatibilidad del LogStore. El notebook registra una excepción `IncompleteBody` en una ejecución anterior.
- El servicio de entrenamiento declara GPU y recursos altos; confirmar que el runtime local pueda satisfacerlos.
- La configuración Compose no equivale a un clúster distribuido: los servicios están declarados para una instalación local de un solo host.
