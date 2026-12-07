FROM eclipse-temurin:21-jre-alpine

ARG JMETER_VERSION=5.6.3

RUN apk add --no-cache curl tar bash \
    && mkdir -p /opt \
    && curl -fsSL "https://archive.apache.org/dist/jmeter/binaries/apache-jmeter-${JMETER_VERSION}.tgz" \
       | tar -xz -C /opt \
    && ln -s "/opt/apache-jmeter-${JMETER_VERSION}/bin/jmeter" /usr/local/bin/jmeter

WORKDIR /jmeter

COPY btc_benchmark.jmx /jmeter/btc_benchmark.jmx
COPY run.sh /jmeter/run.sh
RUN chmod +x /jmeter/run.sh

ENV JVM_ARGS="-Xms256m -Xmx1g" \
    TARGET_HOST="web" \
    TARGET_PORT="8000" \
    JMETER_THREADS="100" \
    JMETER_RAMPUP="15" \
    JMETER_DURATION="30"

ENTRYPOINT ["/jmeter/run.sh"]
