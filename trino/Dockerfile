# Собственный образ Trino: официальный образ не содержит PostgreSQL JDBC-драйвера,
# а JDBC-каталогу Iceberg он обязан лежать на classpath плагина iceberg
# (доки Trino 484: "the class must be on the Iceberg plugin's classpath").
FROM trinodb/trino:484
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar /usr/lib/trino/plugin/iceberg/postgresql-42.7.3.jar
