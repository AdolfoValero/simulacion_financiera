-- =============================================================
-- Hive Metastore database — owned by the hive user
-- (already created via POSTGRES_DB in docker-compose.yml)
-- =============================================================

-- =============================================================
-- Superset metadata database
-- =============================================================
CREATE USER superset WITH PASSWORD 'superset';
CREATE DATABASE superset OWNER superset;
GRANT ALL PRIVILEGES ON DATABASE superset TO superset;
