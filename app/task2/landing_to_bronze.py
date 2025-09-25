import requests
from pyspark.sql import SparkSession

work_dir = "/opt/airflow/spark-apps/task2/bronze"

def download_data(local_file_path, file_name):
    url = "https://ftp.goit.study/neoversity/"
    downloading_url = url + file_name + ".csv"
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url)

    # Check if the request was successful (status code 200)
    if response.status_code == 200:
        # Open the local file in write-binary mode and write the content of the response to it
        file_path = local_file_path + "/" + file_name + ".csv"

        with open(file_path, 'wb') as file:
            file.write(response.content)

        print(f"File downloaded successfully and saved as {file_path}")
    else:
        exit(f"Failed to download the file. Status code: {response.status_code}")


def dump_table_from_ftp(spark, table_name):
    download_data(work_dir, table_name)

    file_path = f"{work_dir}/{table_name}.csv"

    df = spark.read.csv(file_path, header=True)

    df.write \
        .save(f"{work_dir}/{table_name}", mode="overwrite", format="parquet")

    df.show()


# # Створення Spark сесії
spark = SparkSession.builder \
    .appName("YLebedievTask2LandingBronze") \
    .getOrCreate()

dump_table_from_ftp(spark, "athlete_bio")
dump_table_from_ftp(spark, "athlete_event_results")

spark.stop()
