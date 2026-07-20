FROM apache/hive:4.2.0

ARG POSTGRESQL_JDBC_VERSION=42.7.8
ARG POSTGRESQL_JDBC_SHA256=2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7

USER hive

RUN set -eux; \
    driver_path="/opt/hive/lib/postgresql-${POSTGRESQL_JDBC_VERSION}.jar"; \
    curl --fail --show-error --silent --location --retry 3 \
      "https://repo.maven.apache.org/maven2/org/postgresql/postgresql/${POSTGRESQL_JDBC_VERSION}/postgresql-${POSTGRESQL_JDBC_VERSION}.jar" \
      --output "${driver_path}"; \
    echo "${POSTGRESQL_JDBC_SHA256}  ${driver_path}" | sha256sum --check; \
    chmod 0644 "${driver_path}"
