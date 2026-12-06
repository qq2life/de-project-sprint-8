import os

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, to_json, col, lit, struct,
    unix_timestamp, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)

from kafka_config import KAFKA_OPTIONS


# Настройки приложения
SPARK_PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0",
    "org.postgresql:postgresql:42.4.0",
])

POSTGRES_OPTIONS = {
    "url": "jdbc:postgresql://localhost:5432/de",
    "driver": "org.postgresql.Driver",
    "user": "jovyan",
    "password": "jovyan",
}

CHECKPOINT_PATH = "/workspace/checkpoints/restaurant_stream"


# Схема входящих сообщений Kafka
INCOMING_MESSAGE_SCHEMA = StructType([
    StructField("restaurant_id", StringType()),
    StructField("adv_campaign_id", StringType()),
    StructField("adv_campaign_content", StringType()),
    StructField("adv_campaign_owner", StringType()),
    StructField("adv_campaign_owner_contact", StringType()),
    StructField("adv_campaign_datetime_start", LongType()),
    StructField("adv_campaign_datetime_end", LongType()),
    StructField("datetime_created", LongType()),
])


def create_spark_session():
    """Создание SparkSession."""
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("RestaurantSubscribeStreamingService")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.sql.redaction.options.regex",
            "(?i)password|secret|token|jaas"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_subscribers(spark):
    """Чтение подписчиков ресторанов из PostgreSQL."""
    return (
        spark.read
        .format("jdbc")
        .options(**POSTGRES_OPTIONS)
        .option("dbtable", "public.subscribers_restaurants")
        .load()
        .select("restaurant_id", "client_id")
        .dropDuplicates()
    )


def read_campaigns(spark):
    """Чтение потока рекламных кампаний из Kafka."""
    return (
        spark.readStream
        .format("kafka")
        .options(**KAFKA_OPTIONS)
        .option("subscribe", os.environ["KAFKA_INPUT_TOPIC"])
        .option("startingOffsets", "earliest")
        .load()
    )


def filter_campaigns(raw_df):
    """Десериализация и фильтрация действующих акций."""
    parsed_df = (
        raw_df.select(
            from_json(
                col("value").cast("string"),
                INCOMING_MESSAGE_SCHEMA
            ).alias("data")
        )
        .select("data.*")
    )

    validated_df = parsed_df.na.drop(
        subset=INCOMING_MESSAGE_SCHEMA.fieldNames()
    )

    current_timestamp_utc = unix_timestamp(current_timestamp())

    return validated_df.filter(
        (col("adv_campaign_datetime_start") <= current_timestamp_utc)
        &
        (col("adv_campaign_datetime_end") >= current_timestamp_utc)
    )


def enrich_campaigns(campaigns_df, subscribers_df):
    """Обогащение рекламных кампаний данными подписчиков."""
    return (
        campaigns_df.join(
            subscribers_df,
            on="restaurant_id",
            how="inner"
        )
        .withColumn(
            "trigger_datetime_created",
            unix_timestamp(current_timestamp()).cast("int")
        )
    )


def foreach_batch_function(df, epoch_id):
    """Запись одного микробатча в PostgreSQL и Kafka."""

    # Сохраняем результат вычислений для двух целевых систем
    df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        row_count = df.count()

        if row_count == 0:
            print(f"Batch {epoch_id}: no matching campaigns", flush=True)
            return

        # Записываем данные в PostgreSQL с пустым feedback
        feedback_df = df.withColumn(
            "feedback", lit(None).cast("string")
        )

        (
            feedback_df.write
            .format("jdbc")
            .options(**POSTGRES_OPTIONS)
            .option("dbtable", "public.subscribers_feedback")
            .mode("append")
            .save()
        )

        print(
            f"Batch {epoch_id}: PostgreSQL saved {row_count} rows",
            flush=True
        )

        # Сериализуем данные в JSON без поля feedback
        kafka_df = df.select(
            to_json(
                struct(*[col(name) for name in df.columns])
            ).alias("value")
        )

        # Consumer group не нужна при отправке сообщений
        kafka_write_options = {
            key: value
            for key, value in KAFKA_OPTIONS.items()
            if key != "kafka.group.id"
        }

        # Отправляем результат в выходной топик Kafka
        (
            kafka_df.write
            .format("kafka")
            .options(**kafka_write_options)
            .option("topic", os.environ["KAFKA_OUTPUT_TOPIC"])
            .save()
        )

        print(
            f"Batch {epoch_id}: Kafka sent {row_count} messages",
            flush=True
        )

    finally:
        # Освобождаем память даже при возникновении ошибки
        df.unpersist()


def main():
    spark = create_spark_session()

    try:
        subscribers_df = read_subscribers(spark)
        raw_df = read_campaigns(spark)
        campaigns_df = filter_campaigns(raw_df)

        result_df = enrich_campaigns(
            campaigns_df,
            subscribers_df
        )

        query = (
            result_df.writeStream
            .outputMode("append")
            .foreachBatch(foreach_batch_function)
            .option("checkpointLocation", CHECKPOINT_PATH)
            .start()
        )

        print("Streaming started", flush=True)

        query.awaitTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
