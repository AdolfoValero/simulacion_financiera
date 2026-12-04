FROM apache/superset:4.1.4

USER root
RUN pip install --no-cache-dir \
    trino \
    sqlalchemy-trino
USER superset
