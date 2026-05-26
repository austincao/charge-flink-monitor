FROM maven:3.9.9-eclipse-temurin-17 AS builder
WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -DskipTests package

FROM flink:1.20.4-java17
COPY --from=builder /build/target/charge-flink-job-1.0.0.jar /opt/flink/usrlib/charge-flink-job.jar
COPY submit.sh /opt/flink/submit.sh
RUN chmod +x /opt/flink/submit.sh
ENTRYPOINT ["/opt/flink/submit.sh"]
