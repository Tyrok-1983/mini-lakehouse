# Сборка: JDK 21 + Maven; рантайм: Spark-дистрибутив (apache/spark, Java 17 внутри —
# поэтому pom собирает с target 17). bitnami/spark удалён из Docker Hub (2025-09).
# Юнит-тесты на этапе сборки; shade-джарник без пакетов с сети (--packages не нужен).
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn -q dependency:go-offline
COPY src ./src
RUN mvn -q test && mvn -q package -DskipTests

# ВАЖНО: дефолтный тег apache/spark:3.5.1 несёт Java 11 (class file 55.0) — jar-ники,
# собранные с target 17 (61.0), падают UnsupportedClassVersionError. Java 17 в Spark
# 3.5.x живёт ТОЛЬКО в суффиксированном теге scala2.12-java17-ubuntu (подтверждён
# каталогом 3.5.1/scala2.12-java17-ubuntu в репозитории apache/spark-docker).
# scala2.12 выбран не случайно: iceberg-артефакты в pom — 3.5_2.12.
FROM apache/spark:3.5.1-scala2.12-java17-ubuntu
# Рантайм Iceberg: дистрибутив Spark не содержит iceberg — кладём джары в /opt/spark/jars,
# их подхватит spark-submit без --packages (сеть на рантайме не нужна).
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.5.2/iceberg-aws-bundle-1.5.2.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar /opt/spark/jars/
USER root
COPY --from=build /app/target/ingest-1.0.0.jar /opt/spark-jobs/ingest.jar
ENV SPARK_MASTER=local[*]
# exec-форма не подставляет ${ENV}; master код читает из SPARK_MASTER сам,
# поэтому флаг --master не нужен (и был бы литералом).
CMD ["/opt/spark/bin/spark-submit", "--driver-memory", "1g", \
     "--class", "com.example.ingest.KafkaToIceberg", "/opt/spark-jobs/ingest.jar"]
