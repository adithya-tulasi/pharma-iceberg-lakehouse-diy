FROM apache/spark:3.5.3-python3

USER root

RUN /opt/spark/bin/spark-shell --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.iceberg:iceberg-aws-bundle:1.6.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 -e ":quit" && cp /tmp/.ivy2/jars/*.jar /opt/spark/jars/ && rm -rf /tmp/.ivy2

RUN mkdir -p /home/spark && chown -R 185:185 /home/spark && pip install -q ipykernel

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER 185
