# syntax=docker/dockerfile:1
# =====================================================================
# P05 - Lakehouse sur avis Amazon Appliances
#
# Une seule image sert a trois usages (voir docker-compose.yml) :
#   1. "hadoop"   : cluster Hadoop mono-noeud (HDFS + YARN) ;
#   2. "pipeline" : client Hadoop qui lance les 3 jobs MapReduce avec
#                   `hadoop jar`, puis charge les tables Iceberg et
#                   execute les requetes SQL DuckDB ;
#   3. "dashboard": Streamlit qui lit les tables Iceberg.
#
# Etape 1 : compilation du jar avec Maven (le meme pom.xml que sur le poste).
# =====================================================================
FROM maven:3.9-eclipse-temurin-25 AS build

WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline -DskipTests || true
COPY src ./src
RUN mvn -B -q package -DskipTests

# =====================================================================
# Etape 2 : image d'execution
# =====================================================================
FROM eclipse-temurin:25-jdk-jammy

ARG HADOOP_VERSION=3.4.1
ARG HADOOP_MIRROR=https://dlcdn.apache.org/hadoop/common

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_LOG_DIR=/data/hadoop-logs \
    JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/java/openjdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    # Hadoop 3 refuse de demarrer si ces variables ne sont pas definies
    HDFS_NAMENODE_USER=root \
    HDFS_DATANODE_USER=root \
    HDFS_SECONDARYNAMENODE_USER=root \
    YARN_RESOURCEMANAGER_USER=root \
    YARN_NODEMANAGER_USER=root \
    MAPRED_USER=root \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        curl openssh-server procps python3 python3-pip rsync \
 && rm -rf /var/lib/apt/lists/*

# --- Hadoop 3.4.1 (binaires officiels) -------------------------------
RUN curl -fsSL -o /tmp/hadoop.tgz \
        "${HADOOP_MIRROR}/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
 && mkdir -p "${HADOOP_HOME}" \
 && tar -xzf /tmp/hadoop.tgz -C "${HADOOP_HOME}" --strip-components=1 \
 && rm -f /tmp/hadoop.tgz \
 && hadoop version | head -3

# --- configuration du cluster mono-noeud -----------------------------
COPY docker/core-site.xml docker/hdfs-site.xml docker/mapred-site.xml docker/yarn-site.xml \
     ${HADOOP_CONF_DIR}/
COPY docker/hadoop-env.sh ${HADOOP_CONF_DIR}/hadoop-env.sh
COPY docker/ssh_config /root/.ssh/config
COPY docker/entrypoint-hadoop.sh /usr/local/bin/entrypoint-hadoop.sh
RUN chmod +x /usr/local/bin/entrypoint-hadoop.sh

# --- dependances Python (pipeline SQL + dashboard) -------------------
COPY docker/requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt \
 && python3 -c "import duckdb; duckdb.connect().execute('INSTALL iceberg')" \
 && python3 -c "import duckdb, pandas, plotly, streamlit; print('python ok')"

# --- jar construit a l'etape 1 --------------------------------------
COPY --from=build /build/target/p05-jobs.jar /opt/p05/p05-jobs.jar

WORKDIR /workspace
EXPOSE 8501 9870 8088
CMD ["bash"]
