FROM python:3.11-slim

# Install Java and system dependencies
RUN apt-get update && apt-get install -y \
    default-jre-headless \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Install Hadoop client
ENV HADOOP_VERSION=3.2.1
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

RUN wget -q https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz && \
    tar -xzf hadoop-${HADOOP_VERSION}.tar.gz -C /opt && \
    mv /opt/hadoop-${HADOOP_VERSION} ${HADOOP_HOME} && \
    rm hadoop-${HADOOP_VERSION}.tar.gz

# Set up working directory
WORKDIR /app

# Copy project files
COPY . /app/

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Configure Hadoop to connect to the Docker Hadoop cluster
RUN echo '<?xml version="1.0"?>\n\
<configuration>\n\
    <property>\n\
        <name>fs.defaultFS</name>\n\
        <value>hdfs://namenode:9000</value>\n\
    </property>\n\
</configuration>' > ${HADOOP_HOME}/etc/hadoop/core-site.xml

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PYSPARK_PYTHON=python
ENV PYSPARK_DRIVER_PYTHON=python

# Entry point
ENTRYPOINT ["python"]