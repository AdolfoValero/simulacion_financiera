#!/bin/bash

# 1. Instalar compiladores C++ y librerías SASL del sistema operativo
#apt-get update -y
#apt-get install -y gcc g++ libsasl2-dev libsasl2-modules-gssapi-mit

# 2. Instalar el driver nativo de Spark/Hive (ahora sí va a compilar)
#pip install --no-cache-dir pyhive thrift thrift-sasl

# 3. Crear el admin sin interactuar
#superset fab create-admin --username admin --firstname Admin --lastname User --email admin@localhost --password admin
3superset db upgrade
#superset init

# 4. Arrancar el servidor web
#exec gunicorn --bind 0.0.0.0:8088 --workers 2 --timeout 60 "superset.app:create_app()"



# 1. Construye la imagen limpia con el driver instalado
#docker-compose up -d --build bi_superset

# 2. Crea tu usuario administrador
#docker exec nodo_bi_superset superset fab create-admin --username admin --firstname Admin --lastname User --email admin@localhost --password admin

# 3. Inicializa las tablas internas del sistema
#docker exec nodo_bi_superset superset db upgrade

# 4. Asigna los roles
#docker exec nodo_bi_superset superset init