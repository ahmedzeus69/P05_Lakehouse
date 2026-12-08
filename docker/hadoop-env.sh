#!/usr/bin/env bash
# =====================================================================
# P05 - Environnement des demons Hadoop dans le conteneur.
#
# Hadoop 3.4.1 est concu pour Java 8/11. Sur Java 17, plusieurs classes
# du JDK sont encapsulees (JEP 396) : il faut ouvrir explicitement les
# paquets utilises par la reflexion de YARN/HDFS, sinon le demarrage
# echoue avec « InaccessibleObjectException: module java.base does not
# "opens java.lang" to unnamed module ».
# =====================================================================
export JAVA_HOME=/opt/java/openjdk
export HADOOP_HOME=/opt/hadoop
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
export HADOOP_LOG_DIR=/data/hadoop-logs
export HADOOP_PID_DIR=/data/hadoop-pids
export HADOOP_IDENT_STRING=root
export HADOOP_DAEMON_TIMEOUT=120
export HADOOP_ROOT_LOGGER=INFO,console

HADOOP_ADD_OPENS="--add-opens=java.base/java.lang=ALL-UNNAMED \
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
--add-opens=java.base/java.util=ALL-UNNAMED \
--add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
--add-opens=java.base/java.io=ALL-UNNAMED \
--add-opens=java.base/java.text=ALL-UNNAMED \
--add-opens=java.base/java.net=ALL-UNNAMED \
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
--add-opens=java.desktop/java.awt.font=ALL-UNNAMED"

export HADOOP_OPTS="$HADOOP_OPTS $HADOOP_ADD_OPENS"
export HDFS_NAMENODE_OPTS="$HDFS_NAMENODE_OPTS $HADOOP_ADD_OPENS"
export HDFS_DATANODE_OPTS="$HDFS_DATANODE_OPTS $HADOOP_ADD_OPENS"
export YARN_RESOURCEMANAGER_OPTS="$YARN_RESOURCEMANAGER_OPTS $HADOOP_ADD_OPENS"
export YARN_NODEMANAGER_OPTS="$YARN_NODEMANAGER_OPTS $HADOOP_ADD_OPENS"
export MAPRED_HISTORYSERVER_OPTS="$HADOOP_ADD_OPENS"
