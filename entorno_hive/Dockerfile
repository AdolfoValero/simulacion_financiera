FROM eclipse-temurin:11-jre-jammy

ARG HIVE_VERSION=3.1.3
ARG HADOOP_VERSION=3.3.6

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    netcat-openbsd \
    dos2unix \
    && rm -rf /var/lib/apt/lists/*

# Hadoop
RUN curl -sL https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
    | tar -xz -C /opt/ && \
    mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop

ENV HADOOP_HOME=/opt/hadoop
ENV PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH

# Hive 3.1.3 — compatible with Spark 3.5.x Thrift protocol
RUN curl -sL https://archive.apache.org/dist/hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz \
    | tar -xz -C /opt/ && \
    mv /opt/apache-hive-${HIVE_VERSION}-bin /opt/hive

ENV HIVE_HOME=/opt/hive
ENV PATH=$HIVE_HOME/bin:$PATH

# Remove bundled guava and replace with Hadoop-compatible version
RUN rm -f $HIVE_HOME/lib/guava-19.0.jar && \
    curl -o $HIVE_HOME/lib/guava-27.0-jre.jar \
    https://repo1.maven.org/maven2/com/google/guava/guava/27.0-jre/guava-27.0-jre.jar

# PostgreSQL JDBC driver
RUN curl -o $HIVE_HOME/lib/postgresql-42.7.3.jar \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar

# =========================================================
# NUEVAS ARMAS: JARS PARA AWS S3 (Compatibles con Hadoop 3.3.6)
# =========================================================
RUN curl -o $HIVE_HOME/lib/hadoop-aws-3.3.6.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.6/hadoop-aws-3.3.6.jar && \
    curl -o $HIVE_HOME/lib/aws-java-sdk-bundle-1.12.367.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.367/aws-java-sdk-bundle-1.12.367.jar

# Directory structure:
#   /warehouse  → default Delta Lake table data
#   /catalog    → Hive Metastore catalog root (separate from data)
RUN mkdir -p /warehouse /catalog

COPY hive-site.xml $HIVE_HOME/conf/hive-site.xml
COPY entrypoint.sh /entrypoint.sh
RUN dos2unix /entrypoint.sh && chmod +x /entrypoint.sh

EXPOSE 9083
ENTRYPOINT ["/entrypoint.sh"]