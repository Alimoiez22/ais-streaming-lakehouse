# Spark 4.3.0 (PySpark) with the Kafka source. Image pinned by digest, jars by SHA-256.
# kafka-clients 3.9.2 and commons-pool2 2.13.1 are the versions named in the Spark 4.3.0 POM.
FROM spark:4.3.0-scala2.13-java17-python3-ubuntu@sha256:9299440f25f2efa4590b558c875acad5b4fd1178063c385fe8bc3078a6cd2910
ARG MAVEN=https://repo1.maven.org/maven2
USER root
RUN set -eux; cd /opt/spark/jars; \
    command -v curl >/dev/null || (apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*); \
    fetch() { curl -fsSL -o "$(basename "$1")" "$MAVEN/$1"; echo "$2  $(basename "$1")" | sha256sum -c -; }; \
    fetch org/apache/spark/spark-sql-kafka-0-10_2.13/4.3.0/spark-sql-kafka-0-10_2.13-4.3.0.jar \
          3e458fbf575e8bcdb58f2f3b1a6c51b60e47a75c627f242bc6911fb04de6939b; \
    fetch org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.3.0/spark-token-provider-kafka-0-10_2.13-4.3.0.jar \
          e36eeca0a3950518567fa8d744e9948880fdc79a478baadad00e305d145d97c9; \
    fetch org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar \
          014b4ef36884478a932641818b080c36a8f8e2e92dc771e800c9d2694f4f83d8; \
    fetch org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar \
          f77a5060d6936a9144023584232f9de3f2248f1abfe156e9d31795f18770674f; \
    mkdir -p /lake && chown spark:spark /lake
USER spark
