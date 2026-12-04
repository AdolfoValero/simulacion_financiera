import os
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler

CLIENTES_PATH = os.getenv("PHASE05_CLIENTES_PATH", "s3a://datalake/bronze/clientes")
HISTORIAL_PATH = os.getenv("PHASE05_HISTORIAL_PATH", "s3a://datalake/bronze/historial")
OUTPUT_PATH = os.getenv("PHASE05_OUTPUT_PATH", "s3a://datalake/silver/analisis/clientes_scoring")
DRIVER_MEMORY = os.getenv("PHASE05_DRIVER_MEMORY", "8g")

spark = (
    SparkSession.builder.appName("Phase05CustomerScoring")
    .master("local[*]")
    .config("spark.driver.memory", DRIVER_MEMORY)
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.3.2")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config(
        "spark.delta.logStore.class",
        "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore",
    )
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    clientes = spark.read.format("delta").load(CLIENTES_PATH)
    historial = spark.read.format("delta").load(HISTORIAL_PATH)
    print(f"Clientes: {clientes.count():,}")
    print(f"Historial: {historial.count():,}")

    for name, frame, required in (
        ("clientes", clientes, {"id_cliente", "edad", "ingreso_mensual"}),
        ("historial", historial, {"id_cliente"}),
    ):
        missing = required - set(frame.columns)
        if missing:
            raise ValueError(f"Faltan columnas en {name}: {sorted(missing)}")

    payment_column = next(
        (column for column in ("pago_realizado", "pago", "pago_fijo") if column in historial.columns),
        None,
    )
    if payment_column is None:
        raise ValueError("El historial requiere pago_realizado, pago o pago_fijo")

    pago = F.col(payment_column).cast("double")
    features_historial = historial.groupBy("id_cliente").agg(
        F.avg(pago).alias("avg_pago"),
        F.stddev(pago).alias("std_pago"),
        F.count(pago).alias("frecuencia_pagos"),
        F.max(pago).alias("pago_maximo"),
    )
    perfil = clientes.join(features_historial, on="id_cliente", how="inner")

    input_columns = ["edad", "ingreso_mensual", "avg_pago", "std_pago", "frecuencia_pagos"]
    assembler = VectorAssembler(
        inputCols=input_columns,
        outputCol="features_raw",
        handleInvalid="skip",
    )
    perfil_features = assembler.transform(perfil)

    sample_fraction = float(os.getenv("PHASE05_TRAIN_SAMPLE", "0.02"))
    train_sample = perfil_features.sample(False, sample_fraction, seed=42)
    scaler_model = StandardScaler(
        inputCol="features_raw",
        outputCol="features",
        withStd=True,
        withMean=True,
    ).fit(train_sample)
    train_scaled = scaler_model.transform(train_sample)
    kmeans_model = KMeans(k=5, seed=42, featuresCol="features").fit(train_scaled)

    scored = kmeans_model.transform(scaler_model.transform(perfil_features))
    if "h3_index_res8" in scored.columns:
        territorial = scored.groupBy("h3_index_res8").agg(
            F.avg("prediction").alias("cluster_promedio"),
            F.avg("ingreso_mensual").alias("ingreso_zona"),
            F.count("id_cliente").alias("densidad_clientes"),
        ).withColumn(
            "indice_potencial",
            F.col("ingreso_zona") * F.col("densidad_clientes") / F.lit(1000),
        )
        scored = scored.join(territorial, on="h3_index_res8", how="left")

    scored.write.format("delta").mode("overwrite").save(OUTPUT_PATH)
    print(f"Scoring guardado en: {OUTPUT_PATH}")
finally:
    spark.stop()
