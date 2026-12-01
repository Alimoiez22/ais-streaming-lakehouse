# Flink 2.2.1 with the Kafka SQL connector and the Parquet format (ADR-001).
# Image pinned by digest; every extra jar is pinned by SHA-256.
FROM flink:2.2.1-scala_2.12-java17@sha256:a79ffbbabb1212f3cbf658cb589ab1d3b962f7dad04eb6cd68030e83926e7a16
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; cd /opt/flink/lib; \
    fetch() { curl -fsSL -o "$(basename "$1")" "$MAVEN/$1"; echo "$2  $(basename "$1")" | sha256sum -c -; }; \
    fetch org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar \
          5605c691d11a501382c383fecba37a7a552467da5ab7ba904ef5d6f3d62c5616; \
    fetch org/apache/flink/flink-sql-parquet/2.2.1/flink-sql-parquet-2.2.1.jar \
          fb8a342e7f2a4a3d7b24ab0bfb3e776a4ec426e9e1de4efa6e433fe69b9400eb; \
    fetch org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar \
          492b2a559f2a1dad3808b51d9a26a575dbb1202004c9f85f5059c520e0632127; \
    chown flink:flink /opt/flink/lib/*.jar
