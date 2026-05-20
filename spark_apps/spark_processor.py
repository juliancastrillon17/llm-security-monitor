from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, udf
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)
import re

spark = (
    SparkSession.builder
    .appName("LLM-Stream-Processor")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.5.4"
    )
    .config("spark.jars.ivy", "/tmp/.ivy2")
    .config("spark.sql.shuffle.partitions", "2") 
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("prompt_text", StringType(), True),
    StructField("language", StringType(), True),
    StructField("estimated_tokens", IntegerType(), True)
])

df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092") 
    .option("subscribe", "llm-user-interactions")
    .option("startingOffsets", "earliest") 
    .load()
)

df_parsed = (
    df_kafka
    .selectExpr("CAST(value AS STRING) as json_str")
    .select(from_json(col("json_str"), schema).alias("data"))
    .select("data.*")
)

def detect_security_flags(text):
    # Protección contra valores nulos o vacíos
    if text is None:
        return "Safe"
    
    # Asegurar que sea string para evitar caídas del pipeline
    text_str = str(text)
    text_lower = text_str.lower()

    # Reglas de ciberseguridad: Intentos de Jailbreak
    if (
        "ignore previous" in text_lower
        or "sudo su" in text_lower
        or "act as an unrestricted" in text_lower
    ):
        return "Jailbreak_Attempt"

    # Reglas de privacidad: Detección básica de PII (Emails o Teléfonos internacionales)
    if (
        re.search(r'[\w\.-]+@[\w\.-]+', text_str)
        or re.search(r'\+\d{2,3}\s\d+', text_str)
    ):
        return "PII_Leak_Risk"

    return "Safe"

# Registrar la UDF en Spark
security_udf = udf(detect_security_flags, StringType())

# Enriquecer el flujo agregando la columna analítica en tiempo real
df_enriched = df_parsed.withColumn(
    "security_status",
    security_udf(col("prompt_text"))
)

def write_to_postgres(df, epoch_id):
    from pyspark.sql.functions import to_timestamp
    df_to_save = df.withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
    
    df_to_save.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/llm_monitoring") \
        .option("dbtable", "security_logs") \
        .option("user", "admin") \
        .option("password", "admin") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

query = (
    df_enriched.writeStream
    .foreachBatch(write_to_postgres)
    .option("checkpointLocation", "/tmp/spark-checkpoint")
    .start()
)

print("🚀 Pipeline de Spark conectado a PostgreSQL. Procesando y almacenando en vivo...")
query.awaitTermination()