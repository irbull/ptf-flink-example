# Builds the function jar, then a Flink 2.3 image with the Kafka SQL connector.

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package -DskipTests

FROM flink:2.3.0-java21
# The Kafka connector release built for Flink 2.2 (5.0.0-2.2) is the latest; it runs on 2.3.
ADD --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar \
    /opt/flink/lib/
# Not on Flink's classpath: CREATE FUNCTION ... USING JAR ships it with the job.
COPY --from=build /src/target/flink-ptf-embed-example-1.0-SNAPSHOT.jar /opt/ptf/flink-ptf-embed-example.jar
COPY demo/sql /opt/sql
