# Сборка: JDK 21 + Maven (тесты DQ прогоняются mvn test внутри сборки);
# рантайм: Spark-дистрибутив (apache/spark, Java 17 внутри — поэтому pom собирает
# с target 17). bitnami/spark удалён из Docker Hub (2025-09).
# shade-джарник содержит iceberg-runtime + aws-bundle.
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
# scala2.12 соответствует iceberg-артефактам 3.5_2.12 в pom.
FROM apache/spark:3.5.1-scala2.12-java17-ubuntu
USER root
COPY --from=build /app/target/jobs-1.0.0.jar /opt/spark-jobs/jobs.jar
ENV SPARK_MASTER=local[*]
# Класс и jar — в CMD (элементы exec-формы не подставляют ${ENV};
# master код читает из SPARK_MASTER сам, флаг --master не нужен).
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["--driver-memory", "1g", "--class", "com.example.jobs.CleanJob", "/opt/spark-jobs/jobs.jar"]
