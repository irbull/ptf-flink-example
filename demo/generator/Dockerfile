# Compiles ArticleGenerator against the Kafka client jars, then runs it on the Kafka image
# (which has a JRE but no compiler).
FROM apache/kafka:4.2.2 AS kafka

FROM maven:3.9-eclipse-temurin-21 AS build
COPY --from=kafka /opt/kafka/libs /kafka-libs
COPY ArticleGenerator.java /src/
RUN javac -cp '/kafka-libs/*' -d /out /src/ArticleGenerator.java

FROM apache/kafka:4.2.2
COPY --from=build /out /generator
ENTRYPOINT ["java", "-cp", "/generator:/opt/kafka/libs/*", "ArticleGenerator"]
