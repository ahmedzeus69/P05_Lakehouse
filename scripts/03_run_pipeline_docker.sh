#!/usr/bin/env bash
# =====================================================================
# P05 - Pipeline complet execute DANS Docker.
#
#   docker compose run --rm pipeline            # lot dev
#   docker compose run --rm pipeline validation # lot validation
#
# Difference avec scripts/03_run_pipeline.sh (poste Windows) :
#   * les donnees silver sont deposees dans HDFS (hdfs dfs -put) ;
#   * les 3 jobs sont lances par la commande officielle `hadoop jar`
#     sur YARN, et non en mode local ;
#   * les sorties sont rapatriees par `hdfs dfs -getmerge` pour etre
#     chargees dans Apache Iceberg (entrepot local, volume monte).
# =====================================================================
set -euo pipefail

LOT="${1:-dev}"
RACINE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RACINE"

JAR="${JAR:-/opt/p05/p05-jobs.jar}"
HDFS_BASE="${P05_HDFS_BASE:-hdfs://hadoop:9000}"
HDFS_SILVER="$HDFS_BASE/p05/silver/$LOT"
HDFS_GOLD="$HDFS_BASE/p05/gold/$LOT"
SILVER="data/silver/$LOT"
GOLD="data/gold/$LOT"
LOGS="data/logs"

mkdir -p "$LOGS" "$GOLD"
: > "$LOGS/temps_docker_$LOT.csv"
echo "etape;secondes" >> "$LOGS/temps_docker_$LOT.csv"

# Toute la sortie est aussi conservee dans un fichier de log du projet.
exec > >(tee -a "$LOGS/03_pipeline_docker_$LOT.log") 2>&1

echo "=============================================================="
echo " P05 - pipeline Docker (HDFS + YARN) - lot $LOT"
echo "=============================================================="
echo "Hadoop   : $(hadoop version | head -1)"
echo "HDFS     : $HDFS_BASE"

echo
echo "== 0/6 Attente du NameNode"
for _ in $(seq 1 90); do
  if hdfs dfs -ls / >/dev/null 2>&1; then break; fi
  sleep 2
done
hdfs dfs -ls / >/dev/null
hdfs dfsadmin -report | grep -E "Live datanodes" || true

echo
echo "== 1/6 Preparation de la zone silver (couche Python)"
python3 scripts/02_prepare_silver.py --lot "$LOT"
N=$(python3 -c "import json;print(json.load(open('$SILVER/manifeste_silver.json'))['N_produits_pour_idf'])")
echo "   N (produits pour l'IDF) = $N"

echo
echo "== 2/6 Depot des fichiers silver dans HDFS"
hdfs dfs -mkdir -p "$HDFS_SILVER" "$HDFS_GOLD"
for fichier in tokens.tsv reviews.tsv; do
  hdfs dfs -rm -f -skipTrash "$HDFS_SILVER/$fichier" >/dev/null 2>&1 || true
  hdfs dfs -put "$SILVER/$fichier" "$HDFS_SILVER/$fichier"
done
hdfs dfs -ls -h "$HDFS_SILVER"
for sortie in mr1_product_tf mr2_product_tfidf mr3_product_month; do
  hdfs dfs -rm -r -f -skipTrash "$HDFS_GOLD/$sortie" >/dev/null 2>&1 || true
done
rm -f "$GOLD"/*.tsv

echo
echo "== 3/6 MR1 - frequences lexicales par produit (hadoop jar / YARN)"
DEBUT=$SECONDS
hadoop jar "$JAR" p05.Mr1TermFrequencies \
  "$HDFS_SILVER/tokens.tsv" "$HDFS_GOLD/mr1_product_tf"
D1=$((SECONDS-DEBUT)); echo "   MR1 : $D1 s"; echo "MR1;$D1" >> "$LOGS/temps_docker_$LOT.csv"

echo
echo "== 4/6 MR2 - TF-IDF (depend de MR1)"
DEBUT=$SECONDS
hadoop jar "$JAR" p05.Mr2TfIdf -Dp05.n="$N" \
  "$HDFS_GOLD/mr1_product_tf" "$HDFS_GOLD/mr2_product_tfidf"
D2=$((SECONDS-DEBUT)); echo "   MR2 : $D2 s"; echo "MR2;$D2" >> "$LOGS/temps_docker_$LOT.csv"

echo
echo "== 5/6 MR3 - tendances mensuelles (independant de MR1/MR2)"
DEBUT=$SECONDS
hadoop jar "$JAR" p05.Mr3MonthlyTrends \
  "$HDFS_SILVER/reviews.tsv" "$HDFS_GOLD/mr3_product_month"
D3=$((SECONDS-DEBUT)); echo "   MR3 : $D3 s"; echo "MR3;$D3" >> "$LOGS/temps_docker_$LOT.csv"

echo
echo "== 6/6 Rapatriement des sorties HDFS puis chargement Iceberg"
for couple in "mr1_product_tf:mr1_product_tf.tsv" \
               "mr2_product_tfidf:mr2_product_tfidf.tsv" \
               "mr3_product_month:mr3_product_month.tsv"; do
  dossier="${couple%%:*}"; fichier="${couple##*:}"
  hdfs dfs -getmerge "$HDFS_GOLD/$dossier" "$GOLD/$fichier"
  echo "   $fichier : $(wc -l < "$GOLD/$fichier") lignes"
done

# L'entrepot a pu etre cree depuis Windows (chemins "file:/C:/...") : ces
# chemins n'existent pas dans le conteneur, on repart donc d'un entrepot vide.
rm -rf "data/warehouse/$LOT"
DEBUT=$SECONDS
java -cp "$JAR" p05.LoadIceberg --silver "$SILVER" --gold "$GOLD" \
  --warehouse "data/warehouse/$LOT" --show
D4=$((SECONDS-DEBUT)); echo "   Iceberg : $D4 s"; echo "Iceberg;$D4" >> "$LOGS/temps_docker_$LOT.csv"

echo
echo "== Requetes SQL (DuckDB sur les tables Iceberg)"
DEBUT=$SECONDS
python3 scripts/04_sql_queries.py "$LOT"
D5=$((SECONDS-DEBUT)); echo "   SQL : $D5 s"; echo "SQL;$D5" >> "$LOGS/temps_docker_$LOT.csv"

echo
echo "== Mesures (F10) : tailles dans HDFS et dans l'entrepot"
{
  echo "lot;etape;emplacement;octets"
  for dossier in mr1_product_tf mr2_product_tfidf mr3_product_month; do
    echo "$LOT;$dossier;hdfs;$(hdfs dfs -du -s "$HDFS_GOLD/$dossier" | awk '{print $1}')"
  done
  for fichier in tokens.tsv reviews.tsv; do
    echo "$LOT;$fichier;hdfs;$(hdfs dfs -du -s "$HDFS_SILVER/$fichier" | awk '{print $1}')"
  done
  echo "$LOT;warehouse;local;$(du -sb "data/warehouse/$LOT" | cut -f1)"
} > "$LOGS/volumes_docker_$LOT.csv"
cat "$LOGS/volumes_docker_$LOT.csv"

echo
echo "== Termine. Lot=$LOT  HDFS=$HDFS_GOLD  entrepot=data/warehouse/$LOT"
