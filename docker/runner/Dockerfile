FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# Install system build dependencies & curl
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    git \
    libpq-dev \
    gcc \
    python3-pip \
    && rm -rf /var/lib/apt/lists/*

# Pre-bake the identical Delta Lake & Hadoop AWS JARs for PySpark Driver
RUN curl -fL https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.3.0/delta-spark_2.12-3.3.0.jar -o /opt/spark/jars/delta-spark_2.12-3.3.0.jar && \
    curl -fL https://repo1.maven.org/maven2/io/delta/delta-storage/3.3.0/delta-storage-3.3.0.jar -o /opt/spark/jars/delta-storage-3.3.0.jar && \
    curl -fL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark/jars/hadoop-aws-3.3.4.jar && \
    curl -fL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

# Install Python data engineering & dbt packages
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# Pre-install DuckDB's httpfs and delta extensions so offline/fast runs work immediately
RUN python3 -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL httpfs; INSTALL delta;')"

WORKDIR /workspace

# Keep container alive for interactive & Makefile commands
CMD ["tail", "-f", "/dev/null"]