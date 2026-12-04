import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, avg, round as sround
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Sesion de Spark con conector Kafka
spark = (
    SparkSession.builder.appName("SparkVentanaTemperatura")
    .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

# Lectura del topic
alertas = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "latest")
    .load()
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
    .withColumn("event_time", to_timestamp(col("timestamp")))
)

# Media por ventana deslizante de 30 s cada 10 s
media = (
    alertas.withWatermark("event_time", "30 seconds")
    .groupBy(window(col("event_time"), "30 seconds", "10 seconds"), col("sensor_id"))
    .agg(sround(avg("temperatura"), 2).alias("temp_media"))
)

consulta = (
    media.writeStream.outputMode("update")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)
consulta.awaitTermination()
