FROM apache/kafka:4.4.0
ARG DEBEZIUM=3.8.0.Final
ADD --chown=appuser https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM}/debezium-connector-postgres-${DEBEZIUM}-plugin.tar.gz /plugins/debezium.tar.gz
RUN cd /plugins && tar xzf debezium.tar.gz && rm debezium.tar.gz
COPY config/connect.properties /connect.properties
CMD ["/opt/kafka/bin/connect-distributed.sh", "/connect.properties"]
