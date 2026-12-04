FROM nvcr.io/nvidia/pytorch:26.05-py3

# 1. Instalamos Java y curl (Vital para descargar nuestras armas)
RUN apt-get update && \
    apt-get install -y openjdk-11-jre-headless curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# 2. Le decimos a PySpark dónde encontrar Java
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# 3. Instalamos tu stack de Python (¡Añadido s3fs para guardar los modelos de PyTorch en MinIO!)
RUN python -m pip install --no-cache-dir --upgrade pip && \
    python -m pip install --no-cache-dir \
    xgboost==2.0.3 \
    pyspark==3.5.3 \
    pandas \
    deltalake \
    polars \
    scipy \
    delta \
    scikit-learn \
    matplotlib \
    jupyterlab \
    s3fs

# =========================================================
# 4. INYECCIÓN LETAL DE JARS (S3 + Delta Lake)
# Encontramos la carpeta secreta de PySpark e inyectamos los JARs
# =========================================================
RUN SPARK_JARS=$(python -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") && \
    echo "Inyectando JARs en: $SPARK_JARS" && \
    curl -o $SPARK_JARS/delta-spark_2.12-3.3.2.jar \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar && \
    curl -o $SPARK_JARS/delta-storage-3.3.2.jar \
      https://repo1.maven.org/maven2/io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar && \
    curl -o $SPARK_JARS/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -o $SPARK_JARS/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    curl -o $SPARK_JARS/commons-pool2-2.12.0.jar \
      https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar

WORKDIR /workspace
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--allow-root", "--no-browser"]

