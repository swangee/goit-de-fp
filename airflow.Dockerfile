FROM apache/airflow:2.9.3

USER root
# Install Spark client
RUN curl -L https://downloads.apache.org/spark/spark-4.0.0/spark-4.0.0-bin-hadoop3.tgz \
    | tar -xz -C /opt/ \
 && ln -s /opt/spark-4.0.0-bin-hadoop3 /opt/spark

RUN apt update && \
    apt-get install -y openjdk-17-jdk && \
    apt-get clean;

# Install Spark provider
USER airflow

ENV SPARK_HOME=/opt/spark
ENV PATH=/opt/spark/bin:$PATH

RUN pip install --no-cache-dir --upgrade apache-airflow==2.9.3 apache-airflow-providers-apache-spark