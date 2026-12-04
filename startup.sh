#!/bin/bash
set -e

echo "Starting postgres + kafka..."
docker compose up -d postgres kafka
sleep 5

echo "Waiting for postgres..."
until docker compose exec postgres pg_isready -U hive -d hive_metastore > /dev/null 2>&1; do
  echo "  postgres not ready yet..."
  sleep 2
done
echo "✓ postgres healthy"

echo "Starting hive_metastore..."
docker compose up -d hive_metastore
sleep 5

echo "Waiting for hive_metastore..."
until docker compose exec hive_metastore nc -z localhost 9083 > /dev/null 2>&1; do
  echo "  hive_metastore not ready yet..."
  sleep 2
done
echo "✓ hive_metastore healthy"

echo "Starting trino..."
docker compose up -d trino
sleep 5

echo "Waiting for trino..."
until docker compose exec trino curl -sf http://localhost:8080/v1/info > /dev/null 2>&1; do
  echo "  trino not ready yet..."
  sleep 2
done
echo "✓ trino healthy"

echo "Starting spark_etl..."
docker compose up -d spark_etl
echo "  (Spark takes ~30s to start Jupyter)"

echo "Starting bi_superset..."
docker compose up -d bi_superset
echo "  (Superset takes ~30s to initialize)"

echo "Starting sql_scheduler..."
docker compose up -d sql_scheduler

echo "Starting optional services..."
docker compose up -d ml_training ml_produccion r_streaming

echo ""
echo "All services started. Checking status..."
docker compose ps
