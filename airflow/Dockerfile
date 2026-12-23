FROM apache/airflow:2.10.3

# Java : necessaire pour que PySpark tourne dans les taches Airflow
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

USER airflow
# Meme version de Spark que les conteneurs spark-* : comportement identique
RUN pip install --no-cache-dir pyspark==3.5.3
COPY --chown=airflow:0 download_jars.py /tmp/download_jars.py
RUN python /tmp/download_jars.py
