from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
import re

work_dir = "/opt/airflow/spark-apps/task2"

def clean_text(text):
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


def clean_table(spark, table_name):
    df = spark.read.parquet(f"{work_dir}/bronze/{table_name}").repartition(100)

    string_columns = [col_name for col_name, data_type in df.dtypes if 'string' in data_type.lower()]

    for col_name in string_columns:
        df = df.withColumn(col_name, clean_text_udf(df[col_name]))

    df = df.dropDuplicates()

    df.write.parquet(f"{work_dir}/silver/{table_name}", mode="overwrite")

    df.show()


clean_text_udf = udf(clean_text, StringType())

# # Створення Spark сесії
spark = SparkSession.builder \
    .appName("YLebedievTask2Bronze2Silver") \
    .getOrCreate()

clean_table(spark, "athlete_bio")
clean_table(spark, "athlete_event_results")

spark.stop()
