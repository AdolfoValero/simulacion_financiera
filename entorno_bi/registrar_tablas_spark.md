# Registrar Tablas Delta en Spark para Superset

## Orden de arranque recomendado
1. Levantar el stack completo: `docker compose up -d`
2. Esperar ~30 segundos a que el Thrift Server arranque
3. Registrar las tablas (pasos abajo)
4. Abrir Superset en `http://localhost:8088`

---

## Paso 1: Entrar al contenedor de Spark

```powershell
docker exec -it nodo_spark bash
```

---

## Paso 2: Registrar las tablas Delta

```bash
$SPARK_HOME/bin/beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n anonymous -e "CREATE TABLE IF NOT EXISTS clientes USING DELTA LOCATION '/home/jovyan/data/processed/DataLake/clientes';"
```

```bash
$SPARK_HOME/bin/beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n anonymous -e "CREATE TABLE IF NOT EXISTS historiales USING DELTA LOCATION '/home/jovyan/data/processed/DataLake/historial';"
```

---

## Paso 3: Verificar que las tablas quedaron registradas

```bash
$SPARK_HOME/bin/beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n anonymous -e "SHOW TABLES;"
```

---

## Paso 4: Salir del contenedor

```bash
exit
```

---

## Conexión en Superset
- **URL:** `http://localhost:8088`
- **Usuario:** `admin`
- **Contraseña:** `admin`
- **SQLAlchemy URI:** `hive://anonymous@spark-etl:10000/default?auth=NOSASL`

---

## Notas importantes
- El registro de tablas es persistente mientras el volumen `./data` exista.
- Si destruyes y reconstruyes el contenedor de Spark, debes volver a registrar las tablas.
- Para agregar nuevas tablas en el futuro, repite el Paso 2 con la nueva tabla y ruta.
