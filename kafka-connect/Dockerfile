FROM confluentinc/cp-kafka-connect:7.4.4

USER root

RUN curl -L -o /opt/jmx_prometheus_javaagent-0.15.0.jar \
    https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.15.0/jmx_prometheus_javaagent-0.15.0.jar

COPY kafka-connect.yml /opt/kafka-connect.yml

USER appuser
