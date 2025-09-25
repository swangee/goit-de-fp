.PHONY: setup
setup:
	docker-compose up -d spark-client
	docker exec spark-client bash -c "pip install kafka-python dotenv requests"

.PHONY: part1
part1:
	docker exec spark-client spark-submit --conf spark.jars.ivy=/opt/spark/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 --jars /opt/spark-apps/mysql-connector-j-8.0.32.jar --deploy-mode client /opt/spark-apps/part1.py