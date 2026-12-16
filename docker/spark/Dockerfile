FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# Install curl for downloading Maven JARs and clean up apt cache
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# Pre-bake Delta Lake 3.3.0 and Hadoop AWS (S3A) 3.3.4 JARs into Spark's classpath
RUN curl -fL https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.3.0/delta-spark_2.12-3.3.0.jar -o /opt/spark/jars/delta-spark_2.12-3.3.0.jar && \
    curl -fL https://repo1.maven.org/maven2/io/delta/delta-storage/3.3.0/delta-storage-3.3.0.jar -o /opt/spark/jars/delta-storage-3.3.0.jar && \
    curl -fL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark/jars/hadoop-aws-3.3.4.jar && \
    curl -fL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

# Copy Spark configuration for Delta Lake & MinIO S3A
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Default startup script that handles both master and worker modes
RUN printf '#!/bin/bash\n\
if [ "$SPARK_MODE" = "master" ]; then\n\
  exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master\n\
elif [ "$SPARK_MODE" = "worker" ]; then\n\
  exec /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker "$SPARK_MASTER_URL"\n\
else\n\
  exec "$@"\n\
fi\n' > /opt/spark/entrypoint.sh && chmod +x /opt/spark/entrypoint.sh

USER spark

ENTRYPOINT ["/opt/spark/entrypoint.sh"]