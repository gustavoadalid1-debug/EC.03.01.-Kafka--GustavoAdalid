import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Sesion de Spark con conector Kafka
spark = (
    SparkSession.builder.appName("SparkConteoAlertas")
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
    .option("startingOffsets", "earliest")
    .load()
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
)

# Conteo por sensor
conteo = alertas.groupBy("sensor_id").count().orderBy("sensor_id")

consulta = (
    conteo.writeStream.outputMode("complete")
    .format("console")
    .trigger(processingTime="5 seconds")
    .start()
)
consulta.awaitTermination()
