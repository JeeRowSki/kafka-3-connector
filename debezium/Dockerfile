FROM quay.io/debezium/connect:3.0.8.Final

USER root

ADD https://repo.maven.apache.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar /opt/jmx_exporter/jmx_prometheus_javaagent.jar

RUN chmod 644 /opt/jmx_exporter/jmx_prometheus_javaagent.jar

COPY jmx-exporter.yaml /opt/jmx_exporter/config.yaml

USER kafka
