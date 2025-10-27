# app.py — Batch + Streaming (Spark) y Generador Kafka en un solo archivo
# -----------------------------------------------------------------------------
# Este script implementa:
#   1) Modo "batch"  : Carga CSV, limpia/transforma, hace EDA y guarda en Parquet.
#   2) Modo "gen"    : Genera eventos JSON aleatorios y los envía a un tópico Kafka.
#   3) Modo "stream" : Lee de Kafka con Spark Structured Streaming, calcula
#                      métricas por ventana (conteos y stats) y visualiza (consola + CSV).
#
# Uso:
#   python app.py batch  --in data/sample.csv --out output/batch
#   python app.py gen    --topic events
#   python app.py stream --topic events --out output/stream_metrics
#
# Requisitos:
#   pip install pyspark kafka-python
#   Kafka en localhost:9092 y tópico creado (p. ej., "events").
# -----------------------------------------------------------------------------

import argparse, json, random, time
from datetime import datetime, timezone

def run_batch(inp, out):
    """
    Job Batch:
    - Fuente original: lee CSV con cabecera e inferencia de tipos.
    - Limpieza/transformación: normaliza nombres, castea tipos (timestamp/int), quita duplicados.
    - EDA: imprime conteo, esquema, muestra y estadísticas por categoría (si existen columnas).
    - Almacenamiento: guarda el resultado en Parquet (formato columna, óptimo para analítica).
    """
    # Importes locales para evitar cargar Spark si no se usa este modo
    from pyspark.sql import SparkSession, functions as F

    # 1) Crear sesión de Spark para trabajo batch
    spark = SparkSession.builder.appName("Batch").getOrCreate()

    # 2) Leer CSV (fuente original) con cabecera e inferencia de esquema
    df = spark.read.option("header", True).csv(inp, inferSchema=True)

    # 3) Normalizar nombres de columnas (minúsculas y sin espacios)
    for c in df.columns:
        df = df.withColumnRenamed(c, c.strip().lower())

    # 4) Casts básicos si las columnas existen (robustez ante esquemas distintos)
    if "timestamp" in df.columns:
        df = df.withColumn("timestamp", F.to_timestamp("timestamp"))
    if "value" in df.columns:
        df = df.withColumn("value", F.col("value").cast("int"))

    # 5) Eliminar duplicados
    df = df.dropDuplicates()

    # 6) EDA mínimo en consola: conteo, schema, muestra y stats por categoría
    print("Filas:", df.count())
    df.printSchema()
    df.show(5, truncate=False)

    if set(["category", "value"]).issubset(df.columns):
        (df.groupBy("category")
           .agg(
               F.count("*").alias("n"),
               F.avg("value").alias("avg"),
               F.min("value").alias("min"),
               F.max("value").alias("max"),
           )
           .show(truncate=False)
        )

    # 7) Almacenar resultados procesados en Parquet (sobrescribe si existe)
    df.write.mode("overwrite").parquet(out)
    print("Guardado en:", out)

    # 8) Cerrar la sesión de Spark para liberar recursos
    spark.stop()

def run_gen(topic, brokers):
    """
    Generador de datos (simula tiempo real):
    - Abre un productor Kafka.
    - Envía mensajes JSON con {timestamp UTC, category, value}.
    - Ritmo ~2 eventos/seg (sleep 0.5 s).
    """
    from kafka import KafkaProducer

    # 1) Configurar productor Kafka (serializa Python dict → JSON bytes)
    producer = KafkaProducer(
        bootstrap_servers=brokers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    categories = ["A", "B", "C"]
    print(f"Enviando a tópico '{topic}' (Ctrl+C para salir)")
    try:
        # 2) Bucle infinito enviando eventos aleatorios (Ctrl+C para detener)
        while True:
            event = {
                "timestamp": datetime.now(timezone.utc).isoformat(),  # marca de tiempo UTC ISO-8601
                "category": random.choice(categories),                 # etiqueta discreta
                "value": random.randint(1, 100),                       # métrica simple
            }
            producer.send(topic, event)  # envío asíncrono a Kafka
            producer.flush()             # forzar envío inmediato para pruebas
            time.sleep(0.5)              # ritmo de generación
    except KeyboardInterrupt:
        print("Generador detenido.")

def run_stream(topic, brokers, out, win="10 seconds", trigger="5 seconds"):
    """
    Streaming con Spark Structured Streaming:
    - Fuente: Kafka (columna 'value' en bytes).
    - Parsing: convierte JSON → columnas tipadas; crea 'event_time' (timestamp).
    - Agregación: ventana tumbling (win) por categoría; calcula events/avg/min/max.
    - Sinks: consola (para ver en vivo) y CSV (para monitoreo/dashboard).
    """
    from pyspark.sql import SparkSession, functions as F, types as T

    # 1) Crear sesión para streaming y reducir ruido de logs
    spark = SparkSession.builder.appName("Stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 2) Lectura de Kafka: cada registro trae 'key' y 'value' (bytes), más metadatos
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")  # comenzar desde lo más reciente
        .load()
    )

    # 3) Esquema esperado del JSON que manda el generador
    schema = T.StructType([
        T.StructField("timestamp", T.StringType()),
        T.StructField("category",  T.StringType()),
        T.StructField("value",     T.IntegerType()),
    ])

    # 4) Parseo del JSON desde 'value' → columnas; tipar tiempo de evento
    events = (
        kafka_df
        .select(F.from_json(F.col("value").cast("string"), schema).alias("j"))
        .select("j.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .drop("timestamp")
    )

    # 5) Ventana tumbling y agregaciones por categoría (con watermark para late data)
    aggs = (
        events
        .withWatermark("event_time", "30 seconds")  # tolera hasta 30s de retraso
        .groupBy(F.window("event_time", win).alias("w"), F.col("category"))
        .agg(
            F.count("*").alias("events"),
            F.avg("value").alias("avg"),
            F.min("value").alias("min"),
            F.max("value").alias("max"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "category", "events", "avg", "min", "max"
        )
    )

    # 6) Sink a consola: visualización rápida en tiempo real
    (
        aggs.writeStream
        .outputMode("update")            # actualiza filas agregadas
        .format("console")               # imprime en consola
        .option("truncate", False)       # no cortar columnas largas
        .trigger(processingTime=trigger) # micro-lote cada 'trigger'
        .start()
    )

    # 7) Sink a archivos CSV: fácil de graficar o leer por otro proceso
    (
        aggs.writeStream
        .outputMode("update")
        .format("csv")
        .option("path", out)                   # carpeta destino de CSVs
        .option("checkpointLocation", out+"_chk") # checkpoint (estado del stream)
        .trigger(processingTime=trigger)
        .start()
    )

    print("Streaming activo → consola y carpeta:", out)
    # 8) Mantener el proceso corriendo hasta interrupción manual
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    # CLI con subcomandos para elegir modo de ejecución: batch / gen / stream
    ap = argparse.ArgumentParser(description="Batch + Streaming (Spark) y Generador Kafka")
    sub = ap.add_subparsers(dest="mode", required=True)

    # Subcomando: batch (entrada CSV → Parquet)
    b = sub.add_parser("batch", help="Ejecuta limpieza/EDA y guarda Parquet")
    b.add_argument("--in", dest="inp", required=True, help="Ruta CSV de entrada")
    b.add_argument("--out", required=True, help="Carpeta de salida Parquet")

    # Subcomando: gen (productor Kafka para simular tiempo real)
    g = sub.add_parser("gen", help="Genera eventos a Kafka")
    g.add_argument("--topic", default="events", help="Tópico Kafka destino")
    g.add_argument("--brokers", default="localhost:9092", help="Bootstrap servers Kafka")

    # Subcomando: stream (lector Kafka + agregaciones por ventana)
    s = sub.add_parser("stream", help="Consume Kafka y calcula métricas por ventana")
    s.add_argument("--topic", default="events", help="Tópico Kafka a leer")
    s.add_argument("--brokers", default="localhost:9092", help="Bootstrap servers Kafka")
    s.add_argument("--out", default="output/stream_metrics", help="Carpeta para CSVs")
    s.add_argument("--win", default="10 seconds", help="Tamaño de ventana (e.g., '10 seconds' o '1 minute')")
    s.add_argument("--trigger", default="5 seconds", help="Intervalo del micro-lote")

    # Ejecutar según el modo seleccionado
    args = ap.parse_args()
    if args.mode == "batch":
        run_batch(args.inp, args.out)
    elif args.mode == "gen":
        run_gen(args.topic, args.brokers)
    elif args.mode == "stream":
        run_stream(args.topic, args.brokers, args.out, args.win, args.trigger)
