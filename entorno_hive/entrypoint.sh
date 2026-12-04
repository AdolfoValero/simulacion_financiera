#!/bin/bash
set -e

echo "Waiting for PostgreSQL at ${DB_HOST}:${DB_PORT}..."
until nc -z "${DB_HOST}" "${DB_PORT}"; do
    sleep 2
done
echo "PostgreSQL is available."

# Inject credentials into hive-site.xml
sed -i "s|\${DB_HOST}|${DB_HOST}|g"         $HIVE_HOME/conf/hive-site.xml
sed -i "s|\${DB_PORT}|${DB_PORT}|g"         $HIVE_HOME/conf/hive-site.xml
sed -i "s|\${DB_NAME}|${DB_NAME}|g"         $HIVE_HOME/conf/hive-site.xml
sed -i "s|\${DB_USER}|${DB_USER}|g"         $HIVE_HOME/conf/hive-site.xml
sed -i "s|\${DB_PASSWORD}|${DB_PASSWORD}|g" $HIVE_HOME/conf/hive-site.xml

# Initialize schema if not already present (idempotent)
echo "Initializing Hive schema (skipped if already exists)..."
$HIVE_HOME/bin/schematool -dbType postgres -initSchema 2>&1 || true

echo "Starting Hive Metastore on port 9083..."
exec $HIVE_HOME/bin/hive --service metastore
