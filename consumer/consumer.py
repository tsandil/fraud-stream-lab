from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import from_json, col, when, to_timestamp, from_unixtime, window, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, IntegerType
# Configurations
FRAUD_THRESHOLD = 1000
OUTPUT_MODE = "update"
KAFKA_JAR_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.postgresql:postgresql:42.6.0"
WINDOW_DURATION = "10 minutes"
WATERMARK_DELAY = "10 minutes"
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions"
CHECKPOINT_PATH = "./checkpoints/alerts"
POSTGRES_URL = "jdbc:postgresql://localhost:5434/frauddb"
POSTGRES_TABLE = "fraud_alerts"
POSTGRES_PROPERTIES = {
    "user": "fraud_user",
    "password": "fraud_pass",
    "driver": "org.postgresql.Driver"
}

def build_spark_session(app_name: str, jar_package) -> SparkSession:
    return (
        SparkSession.builder \
        .appName(app_name) \
        .config(
            "spark.jars.packages",
            jar_package
        ) \
        .getOrCreate()
    )

def read_kafka_stream(spark_session: SparkSession, bootstrap_servers: str, topic: str, offset_type: str) -> DataFrame:
    return (
        spark_session.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", offset_type) \
        .load()
    )

def parse_messages(df: DataFrame, schema: str) -> DataFrame:
    parsed_df = df.select(
        from_json(col("value").cast("string"), schema=schema).alias("data")
    ).select("data.*")
    return parsed_df

def add_event_time(df: DataFrame, unix_col: str, ts_col: str) -> DataFrame:
    return df.withColumn(
        ts_col,
        to_timestamp(from_unixtime(col(unix_col)))
    )

def write_alerts(df: DataFrame, checkpoint_path: str):
    return (
        df.writeStream
        .foreachBatch(write_batch_to_postgres)
        .option("checkpointLocation", checkpoint_path)
        .outputMode("update")
        .start()
    )

def write_batch_to_postgres(batch_df, batch_id):
    batch_df = batch_df.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("cc_num"),
        col("total_amt"),
        col("is_suspicious")
    )
    batch_df.write.jdbc(
        url=POSTGRES_URL,
        table=POSTGRES_TABLE,
        mode="append",
        properties=POSTGRES_PROPERTIES
    )
    
def main():
    schema = StructType([
        StructField("trans_num", StringType()),
        StructField("unix_time", LongType()),
        StructField("cc_num", LongType()),
        StructField("merchant", StringType()),
        StructField("category", StringType()),
        StructField("amt", DoubleType()),
        StructField("is_fraud", IntegerType())
    ])

    spark = build_spark_session(app_name='FraudDetection', jar_package=KAFKA_JAR_PACKAGE)
    raw_df = read_kafka_stream(spark_session=spark, bootstrap_servers=BOOTSTRAP_SERVERS, topic=TOPIC, offset_type="latest")
    parsed_df = parse_messages(df=raw_df, schema=schema)
    with_ts_df = add_event_time(df=parsed_df, unix_col="unix_time", ts_col="event_time")

    windowed = with_ts_df \
                            .withWatermark("event_time", WATERMARK_DELAY) \
                            .groupBy(
                                window(col("event_time"), WINDOW_DURATION),
                                col("cc_num")
                            ) \
                            .agg(spark_sum("amt").alias("total_amt"))
    
    alerts = windowed \
                    .withColumn(
                        "is_suspicious",
                        when(col("total_amt") > FRAUD_THRESHOLD, True).otherwise(False)
                    ) \
                    .filter(col("is_suspicious") == True)
    
    streaming_query = write_alerts(df=alerts, checkpoint_path=CHECKPOINT_PATH)
    streaming_query.awaitTermination()

if __name__ == '__main__':
    main()
