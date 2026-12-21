ARG JDK=17
FROM eclipse-temurin:${JDK}-jdk-jammy
RUN apt-get update && apt-get install -y --no-install-recommends strace git unzip curl \
    && rm -rf /var/lib/apt/lists/*
COPY audit-exec.sh isolated.sh isolation.sh IsolationProbe.java sql-check.sh yarn-control.sh /checks/
ENTRYPOINT ["bash", "/checks/audit-exec.sh", "/checks/isolated.sh"]
