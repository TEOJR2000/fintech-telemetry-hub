FROM flink:1.20.1-scala_2.12-java17

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl python3 python3-pip \
    && rm -rf /var/lib/apt/lists/*
RUN ln -s /usr/bin/python3 /usr/bin/python

COPY requirements.txt /opt/flink/requirements.txt
RUN pip3 install --no-cache-dir --timeout=120 --retries=10 -r /opt/flink/requirements.txt

RUN mkdir -p /opt/flink/lib /opt/flink/usrlib \
    && curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar \
       https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    && curl -fsSL -o /opt/flink/lib/flink-connector-jdbc-3.4.0-1.20.jar \
       https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc/3.4.0-1.20/flink-connector-jdbc-3.4.0-1.20.jar \
    && curl -fsSL -o /opt/flink/lib/postgresql-42.7.4.jar \
       https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar

COPY flink_streaming_job.py /opt/flink/usrlib/flink_streaming_job.py
COPY pipeline_logic.py /opt/flink/usrlib/pipeline_logic.py
USER flink
