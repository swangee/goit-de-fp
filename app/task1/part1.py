import os
import sys

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from dotenv import load_dotenv

from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import when, col, trim, from_json, to_timestamp, to_json, current_timestamp, struct, avg, \
    regexp_replace, lower, concat, coalesce, lit, window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, DoubleType

load_dotenv('/opt/spark-apps/task1/.env')

kafka_results_topic = "ylebediev_athlete_event_results"
kafka_agg_topic = "ylebediev_athlete_enriched_agg"

mysql_results_table = "athlete_event_results"
mysql_agg_table = "ylebediev_athlete_enriched_agg"


def create_topic(kafka_admin_client, topic_name):
    new_topic = NewTopic(name=topic_name, num_partitions=1, replication_factor=1)

    try:
        kafka_admin_client.create_topics(new_topics=[new_topic], validate_only=False)
        print(f"Topic '{topic_name}' created successfully.")
    except TopicAlreadyExistsError:
        print(f"Topic '{topic_name}' already exists")
    except Exception as e:
        print(f"An error occurred: {e}")

        raise e


def cast_to_numeric(df: DataFrame, col_name: str, target_type: str = "double", default_value=0.0) -> DataFrame:
    return df.withColumn(col_name,
                         when(col(col_name).isNull(), default_value)
                         .when(trim(col(col_name)) == "", default_value)
                         .when(lower(trim(col(col_name))) == "none", default_value)
                         .when(col(col_name).contains(","), regexp_replace(col(col_name), ",", "."))
                         .otherwise(col(col_name))
                         .cast(target_type)
                         )


def create_agg_table(session: SparkSession, jdbc_url, mysql_config):
    mysql_agg_table_schema = StructType([
        StructField("sport", StringType(), True),
        StructField("medal", StringType(), True),
        StructField("sex", StringType(), True),
        StructField("country_noc", StringType(), True),
        StructField("avg_height", DoubleType(), True),
        StructField("avg_weight", DoubleType(), True),
        StructField("timestamp", TimestampType(), True)
    ])

    session.createDataFrame([], mysql_agg_table_schema) \
        .write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("driver", mysql_config["driver"]) \
        .option("dbtable", mysql_agg_table) \
        .option("user", mysql_config["user"]) \
        .option("password", mysql_config["password"]) \
        .option("createTableOptions",
                "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci") \
        .mode("overwrite") \
        .save()


def get_mysql_config():
    return {
        "host": os.getenv("MYSQL_HOST"),
        "user": os.getenv("MYSQL_USER"),
        "password": os.getenv("MYSQL_PASSWORD"),
        "database": os.getenv("MYSQL_DB", "olympic_dataset"),
        "driver": "com.mysql.cj.jdbc.Driver",
    }


def get_kafka_config():
    return {
        "bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093"),
        "security_protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
        "sasl_mechanism": os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        "sasl_plain_username": os.getenv("KAFKA_SASL_USERNAME", ""),
        "sasl_plain_password": os.getenv("KAFKA_SASL_PASSWORD", "")
    }


def copy_results_to_kafka(jdbc_url, mysql_config, kafka_config, kafka_jaas_config):
    athlete_event_results_table = "athlete_event_results"

    athlete_event_results_mysql_df = spark.read.format('jdbc').options(
        url=jdbc_url,
        dbtable=athlete_event_results_table,
        driver=mysql_config["driver"],  # com.mysql.jdbc.Driver
        user=mysql_config["user"],
        password=mysql_config["password"]) \
        .load()

    # Запис в Kafka topic.
    athlete_event_results_kafka_df = athlete_event_results_mysql_df \
        .select(to_json(struct(col("*"))).alias("value"))

    athlete_event_results_kafka_df \
        .write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"]) \
        .option("kafka.security.protocol", kafka_config["security_protocol"]) \
        .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
        .option("kafka.sasl.jaas.config", kafka_jaas_config) \
        .option("topic", kafka_results_topic) \
        .option("checkpointLocation", "/tmp/checkpoint/chkp-3") \
        .mode("append") \
        .save()


mysql_config = get_mysql_config()
jdbc_url = f"jdbc:mysql://{mysql_config['host']}:3306/{mysql_config['database']}"

kafka_config = get_kafka_config()

kafka_jaas_config = f"org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{kafka_config["sasl_plain_username"]}\" password=\"{kafka_config["sasl_plain_password"]}\";"

kafka_admin_client = KafkaAdminClient(**get_kafka_config())

create_topic(kafka_admin_client, kafka_results_topic)
create_topic(kafka_admin_client, kafka_agg_topic)

# # Створення Spark сесії
spark = SparkSession.builder \
    .config("spark.jars", "/opt/spark-apps/task1/mysql-connector-j-8.0.32.jar") \
    .appName("JDBCToKafkaYLebediev") \
    .getOrCreate()

create_agg_table(spark, jdbc_url, mysql_config)

athlete_bio_table = "athlete_bio"

schema = StructType([
    StructField("athlete_id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("sex", StringType(), True),
    StructField("born", StringType(), True),
    StructField("height", StringType(), True),  # Read as string first
    StructField("weight", StringType(), True),  # Read as string first
    StructField("country", StringType(), True),
    StructField("country_noc", StringType(), True),
    StructField("description", StringType(), True),
    StructField("special_notes", StringType(), True),
])

log_level = "ERROR"
spark.sparkContext.setLogLevel(log_level)

# Етап 1. Зчитування з таблиці olympic_dataset.athlete_bio
athlete_bio_df = spark.read.format('jdbc').options(
    url=jdbc_url,
    dbtable=athlete_bio_table,
    driver=mysql_config["driver"],  # com.mysql.jdbc.Driver
    user=mysql_config["user"],
    password=mysql_config["password"]) \
    .schema(schema) \
    .load()

athlete_bio_df = athlete_bio_df.select("athlete_id", "sex", "country_noc", "height", "weight")

athlete_bio_df = cast_to_numeric(athlete_bio_df, "height")
athlete_bio_df = cast_to_numeric(athlete_bio_df, "weight")

# Етап 2. Фільтрація даних.
athlete_bio_df.show()

# Етап 3. Запис в kafka topic athlete_event_results.
# athlete_event_results_table = "athlete_event_results"
# copy_results_to_kafka(jdbc_url, mysql_config, kafka_config, kafka_jaas_config)

# Етап 4. Обʼєднання стріму athlete_event_results_df з таблицею athlete_bio.
json_schema = StructType([
    StructField("athlete_id", IntegerType(), False),
    StructField("sport", StringType(), False),
    StructField("medal", StringType(), False),
])

df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"]) \
    .option("kafka.security.protocol", kafka_config["security_protocol"]) \
    .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
    .option("kafka.sasl.jaas.config", kafka_jaas_config) \
    .option("subscribe", kafka_results_topic) \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", "10000") \
    .load()

# Вичитка з Kafka та десеріалізація.
athlete_event_results_df = df.selectExpr("CAST(value AS STRING) AS value_deserialized") \
    .withColumn("value_json", from_json(col("value_deserialized"), json_schema)) \
    .select("value_json.*") \
    .drop("value_json", "value_deserialized")

joinedDf = athlete_event_results_df.alias("results").join(
    athlete_bio_df.alias("bio"),
    "athlete_id",
    how="inner"
).select(
    col("results.sport").alias("sport"),
    col("results.medal").alias("medal"),
    col("bio.height").alias("height"),  # Explicitly use bio table's casted height
    col("bio.weight").alias("weight"),  # Explicitly use bio table's casted weight
    col("bio.sex").alias("sex"),
    col("bio.country_noc").alias("country_noc"),
)

filtered_df = joinedDf.filter(
    (joinedDf.height.cast("double").isNotNull()) &
    (joinedDf.height > 0.0) &
    (joinedDf.weight.cast("double").isNotNull()) &
    (joinedDf.weight > 0.0)
)

filtered_df = filtered_df.withColumn("timestamp", current_timestamp())

console_query = filtered_df \
    .writeStream \
    .format("console") \
    .outputMode("update") \
    .option("numRows", 20) \
    .option("truncate", False) \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "/tmp/checkpoint/joined-stream") \
    .start()

print(f"✅ Console query started: {console_query.id}")

# Етап 5. Агрегація і пошук середніх значень.
avg_values_df = filtered_df \
    .groupBy(
    window(timeColumn="timestamp", windowDuration="1 minutes"),
    col("sport"),
    col("medal"),
    col("sex"),
    col("country_noc"),
) \
    .agg(
    avg(col("height").cast("double")).alias("avg_height"),
    avg(col("weight").cast("double")).alias("avg_weight"),
    current_timestamp().alias("calculation_timestamp")
)


# console_query_avg = avgValues \
#     .writeStream \
#     .format("console") \
#     .outputMode("update") \
#     .option("checkpointLocation", "/tmp/checkpoint/avg-console-stream") \
#     .start()
#
# print(f"✅ Console avg query started: {console_query_avg.id}")
#
# console_query_avg.awaitTermination()
# spark.stop()
# sys.exit(0)

def foreach_batch_function(batch_df, batch_id):
    print(f"\n{'=' * 50}")
    print(f"BATCH {batch_id} - START")
    print(f"{'=' * 50}")

    try:
        if batch_df.isEmpty():
            print("Batch is empty - skipping processing")
            return

        print("Batch data (first 10 rows):")
        batch_df.show(10, truncate=False)

        key_expr = lower(concat(
            coalesce(col("sport"), lit("unknown")),
            lit("-"),
            coalesce(col("medal"), lit("unknown")),
            lit("-"),
            coalesce(col("sex"), lit("unknown")),
            lit("-"),
            coalesce(col("country_noc"), lit("unknown"))
        ))

        kafka_agg_key_df = batch_df \
            .withColumn("timestamp", current_timestamp()) \
            .withColumn("key", key_expr.cast("string")) \
            .select("key", to_json(struct(col("*"), col("timestamp"))).alias("value"))

        print("🟢 Kafka records (keys only):")
        kafka_agg_key_df.select("key", "value").show(10, truncate=False)

        kafka_agg_df = batch_df \
            .withColumn("timestamp", current_timestamp()) \
            .withColumn("key", key_expr.cast("string")) \
            .select(
            col("key"),
            to_json(struct(col("*"))).alias("value")
        )

        kafka_agg_df \
            .write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"]) \
            .option("kafka.security.protocol", kafka_config["security_protocol"]) \
            .option("kafka.sasl.mechanism", kafka_config["sasl_mechanism"]) \
            .option("kafka.sasl.jaas.config", kafka_jaas_config) \
            .option("topic", kafka_agg_topic) \
            .save()

        # Збереження збагачених даних до MySQL
        batch_df.write \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", mysql_agg_table) \
            .option("driver", mysql_config["driver"]) \
            .option("user", mysql_config["user"]) \
            .option("password", mysql_config["password"]) \
            .option("batchsize", "1000") \
            .save()
    except Exception as e:
        print(f"❌ Error in batch {batch_id}: {str(e)}")
        import traceback
        traceback.print_exc()

    print(f"BATCH {batch_id} - COMPLETED")
    print(f"{'=' * 50}\n")


# Етап 6. Переливка даних у кінцеві таблиці/топіки.
agg_query = avg_values_df \
    .writeStream \
    .foreachBatch(foreach_batch_function) \
    .outputMode("update") \
    .start()

print(f"✅ Aggregation query started: {agg_query.id}")

agg_query.awaitTermination()
spark.stop()
