#!/usr/bin/env bash
# =====================================================================
# P05 - Demarrage du cluster Hadoop mono-noeud dans le conteneur.
#   NameNode + DataNode (HDFS) puis ResourceManager + NodeManager (YARN).
#   Le conteneur reste ensuite en vie pour servir les jobs MapReduce.
# =====================================================================
set -euo pipefail

mkdir -p /run/sshd /root/.ssh \
         /data/hdfs/name /data/hdfs/data \
         /data/yarn/local /data/yarn/log /data/hadoop-tmp /data/hadoop-logs

if [ ! -f /root/.ssh/id_rsa ]; then
  ssh-keygen -q -t rsa -P '' -f /root/.ssh/id_rsa
fi
grep -qf /root/.ssh/id_rsa.pub /root/.ssh/authorized_keys 2>/dev/null || \
  cat /root/.ssh/id_rsa.pub >> /root/.ssh/authorized_keys
chmod 700 /root/.ssh
chmod 600 /root/.ssh/authorized_keys /root/.ssh/id_rsa /root/.ssh/config

service ssh start >/dev/null

if [ ! -f /data/hdfs/name/current/VERSION ]; then
  echo "== Premier demarrage : formatage du NameNode"
  hdfs namenode -format -force -nonInteractive >/dev/null
fi

echo "== Demarrage de HDFS"
hdfs --daemon start namenode
hdfs --daemon start datanode
hdfs dfsadmin -safemode wait

echo "== Demarrage de YARN"
yarn --daemon start resourcemanager || true
yarn --daemon start nodemanager || true

# Attente du NodeManager : un job lance trop tot echouerait faute de ressources.
for _ in $(seq 1 60); do
  if yarn node -list 2>/dev/null | grep -q "Total Nodes:[[:space:]]*[1-9]"; then break; fi
  sleep 2
done
if ! yarn node -list 2>/dev/null | grep -q "Total Nodes:[[:space:]]*[1-9]"; then
  echo "== ECHEC : aucun NodeManager actif"
  tail -30 /data/hadoop-logs/hadoop-root-resourcemanager-hadoop.log 2>/dev/null || true
  tail -30 /data/hadoop-logs/hadoop-root-nodemanager-hadoop.log 2>/dev/null || true
  exit 1
fi

echo "== Cluster pret :"
hdfs dfsadmin -report | grep -E "Configured Capacity|Live datanodes" || true
yarn node -list 2>/dev/null | tail -3 || true

# Le conteneur doit rester actif : c'est un service du cluster.
exec tail -f /dev/null
