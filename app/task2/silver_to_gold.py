from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, avg, current_timestamp, when, trim, regexp_replace, lower

work_dir = "/opt/airflow/spark-apps/task2"

def cast_to_numeric(df: DataFrame, col_name: str, target_type: str = "double", default_value=0.0) -> DataFrame:
    return df.withColumn(col_name,
                         when(col(col_name).isNull(), default_value)
                         .when(trim(col(col_name)) == "", default_value)
                         .when(lower(trim(col(col_name))) == "none", default_value)
                         .when(col(col_name).contains(","), regexp_replace(col(col_name), ",", "."))
                         .otherwise(col(col_name))
                         .cast(target_type)
                         )


spark = SparkSession.builder \
    .appName("YLebedievTask2Silver2Gold") \
    .getOrCreate()

bio_df = spark.read.parquet(f"{work_dir}/silver/athlete_bio")
results_df = spark.read.parquet(f"{work_dir}/silver/athlete_event_results")

joined_df = results_df.join(bio_df, "athlete_id", "inner") \
    .drop(bio_df.athlete_id) \
    .drop(bio_df.country_noc)

joined_df = cast_to_numeric(joined_df, "height")
joined_df = cast_to_numeric(joined_df, "weight")

cleaned_df = joined_df.filter(
    (joined_df.height.isNotNull()) &
    (joined_df.height > 0.0) &
    (joined_df.weight.isNotNull()) &
    (joined_df.weight > 0.0)
)

avg_values = cleaned_df \
    .groupBy("sport", "medal", "sex", "country_noc") \
    .agg(
    avg(col("height").cast("double")).alias("avg_height"),
    avg(col("weight").cast("double")).alias("avg_weight"),
    current_timestamp().alias("calculation_timestamp")
)
avg_values.write \
    .format("parquet") \
    .mode("overwrite") \
    .save(f"{work_dir}/gold/avg_stats")

avg_values.show()

spark.stop()
