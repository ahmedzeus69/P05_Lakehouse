#!/usr/bin/env bash
# Pipeline complet dans Docker : bronze sur HDFS, silver, MR1/MR3 en
# parallele puis MR2, chargement Iceberg, requetes SQL, mesures.
#
#   LOT=dev docker compose run --rm pipeline
#   LOT=validation docker compose run --rm pipeline
#   P05_RUN_ID=run2 LOT=dev docker compose run --rm pipeline
set -euo pipefail

LOT="${LOT:-${1:-dev}}"
RUN_ID="${P05_RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"
RACINE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RACINE"

JAR="${JAR:-/opt/p05/p05-jobs.jar}"
HDFS_BASE="${P05_HDFS_BASE:-hdfs://hadoop:9000}"
HDFS_BRONZE="$HDFS_BASE/p05/bronze/$LOT"
HDFS_SILVER="$HDFS_BASE/p05/silver/$LOT"
HDFS_GOLD="$HDFS_BASE/p05/gold/$LOT"
HDFS_RUN="$HDFS_GOLD/$RUN_ID"
SILVER="data/silver/$LOT"
GOLD="data/gold/$LOT/$RUN_ID"
LOGS="data/logs"

mkdir -p "$LOGS" "$GOLD"
TEMPS="$LOGS/temps_docker_$LOT.csv"
: > "$TEMPS"
echo "etape;secondes;run_id" >> "$TEMPS"

exec > >(tee -a "$LOGS/03_pipeline_docker_$LOT.log") 2>&1

echo "P05 - pipeline Docker - lot $LOT - run $RUN_ID"

echo
echo "== 0/7 Attente du NameNode"
for _ in $(seq 1 90); do
  if hdfs dfs -ls / >/dev/null 2>&1; then break; fi
  sleep 2
done
for _ in $(seq 1 90); do
  if hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF; then break; fi
  sleep 2
done
hdfs dfs -ls / >/dev/null
echo "   safe mode : $(hdfs dfsadmin -safemode get 2>/dev/null | tail -1)"

echo
echo "== 1/7 Preparation silver"
python3 scripts/02_prepare_silver.py --lot "$LOT"
N=$(python3 -c "import json;print(json.load(open('$SILVER/manifeste_silver.json'))['N_produits_pour_idf'])")
AVIS=$(python3 -c "import json;print(json.load(open('$SILVER/manifeste_silver.json'))['avis_retenus'])")
PRODUITS=$(python3 -c "import json;print(json.load(open('$SILVER/manifeste_silver.json'))['produits_distincts'])")

echo
echo "== 2/7 Controle de coherence du jeu de donnees"
LIGNES=$(wc -l < "$SILVER/reviews.tsv")
LIGNES_TOKENS=$(wc -l < "$SILVER/tokens.tsv")
PRODUITS_MESURES=$(cut -f2 "$SILVER/reviews.tsv" | sort -u | wc -l)
echo "   manifeste : avis=$AVIS produits=$PRODUITS N=$N"
echo "   fichiers  : avis=$LIGNES tokens=$LIGNES_TOKENS produits=$PRODUITS_MESURES"
if [ "$LIGNES" -ne "$AVIS" ] || [ "$LIGNES_TOKENS" -ne "$AVIS" ] || [ "$PRODUITS_MESURES" -ne "$PRODUITS" ]; then
  echo "ERREUR : le manifeste et les fichiers silver ne concordent pas, pipeline arrete"
  exit 1
fi
if [ "$N" -lt 1 ]; then
  echo "ERREUR : N (produits pour IDF) invalide, pipeline arrete"
  exit 1
fi

echo
echo "== 3/7 Depot dans HDFS (bronze + silver)"
hdfs dfs -mkdir -p "$HDFS_BRONZE" "$HDFS_SILVER" "$HDFS_GOLD"
hdfs dfs -put -f data/bronze/manifeste_bronze.json "$HDFS_BRONZE/manifeste_bronze.json"
hdfs dfs -put -f "data/bronze/$LOT.jsonl" "$HDFS_BRONZE/$LOT.jsonl"
for fichier in tokens.tsv reviews.tsv; do
  hdfs dfs -rm -f -skipTrash "$HDFS_SILVER/$fichier" >/dev/null 2>&1 || true
  hdfs dfs -put "$SILVER/$fichier" "$HDFS_SILVER/$fichier"
done
hdfs dfs -ls -h "$HDFS_BRONZE" "$HDFS_SILVER"

echo
echo "== 4/7 MR1 et MR3 en parallele (sorties dans /p05/gold/$LOT/$RUN_ID)"
if hdfs dfs -test -e "$HDFS_RUN"; then
  echo "ERREUR : $HDFS_RUN existe deja, choisir un autre run id"
  exit 1
fi
D1=$(date +%s%N)
hadoop jar "$JAR" p05.Mr1TermFrequencies \
  "$HDFS_SILVER/tokens.tsv" "$HDFS_RUN/mr1_product_tf" &
PID1=$!
D3=$(date +%s%N)
hadoop jar "$JAR" p05.Mr3MonthlyTrends \
  "$HDFS_SILVER/reviews.tsv" "$HDFS_RUN/mr3_product_month" &
PID3=$!
set +e
wait $PID1; C1=$?
wait $PID3; C3=$?
set -e
F1=$(date +%s%N)
T1=$(( (F1 - D1) / 1000000 ))
T3=$(( (F1 - D3) / 1000000 ))
echo "   MR1 : $((T1/1000)) s (code $C1)"
echo "   MR3 : $((T3/1000)) s (code $C3)"
echo "MR1;$((T1/1000));$RUN_ID" >> "$TEMPS"
echo "MR3;$((T3/1000));$RUN_ID" >> "$TEMPS"
if [ "$C1" -ne 0 ] || [ "$C3" -ne 0 ]; then
  echo "ERREUR : un job parallele a echoue (MR1=$C1 MR3=$C3)"; exit 1
fi

echo
echo "== 5/7 MR2 apres succes de MR1"
D2=$(date +%s%N)
hadoop jar "$JAR" p05.Mr2TfIdf -Dp05.n="$N" \
  "$HDFS_RUN/mr1_product_tf" "$HDFS_RUN/mr2_product_tfidf"
T2=$(( ($(date +%s%N) - D2) / 1000000 ))
echo "   MR2 : $((T2/1000)) s"
echo "MR2;$((T2/1000));$RUN_ID" >> "$TEMPS"

echo
echo "== 6/7 Rapatriement puis chargement Iceberg"
for couple in "mr1_product_tf:mr1_product_tf.tsv" \
              "mr2_product_tfidf:mr2_product_tfidf.tsv" \
              "mr3_product_month:mr3_product_month.tsv"; do
  dossier="${couple%%:*}"; fichier="${couple##*:}"
  hdfs dfs -getmerge "$HDFS_RUN/$dossier" "$GOLD/$fichier"
  echo "   $fichier : $(wc -l < "$GOLD/$fichier") lignes"
done

python3 scripts/06_manifeste_gold.py --lot "$LOT" --run "$RUN_ID" \
  --sortie "$GOLD/manifeste_gold.properties"

rm -rf "data/warehouse/$LOT"
DI=$(date +%s%N)
java -cp "$JAR" p05.LoadIceberg --silver "$SILVER" --gold "$GOLD" \
  --warehouse "data/warehouse/$LOT" --props "$GOLD/manifeste_gold.properties" --show
TI=$(( ($(date +%s%N) - DI) / 1000000 ))
echo "   Iceberg : $((TI/1000)) s"
echo "Iceberg;$((TI/1000));$RUN_ID" >> "$TEMPS"

echo
echo "== 7/7 Requetes SQL sur les tables Iceberg"
DS=$(date +%s%N)
python3 scripts/04_sql_queries.py "$LOT"
TS=$(( ($(date +%s%N) - DS) / 1000000 ))
echo "SQL;$((TS/1000));$RUN_ID" >> "$TEMPS"

echo
echo "== Mesures (F10)"
{
  echo "lot;run_id;etape;emplacement;octets"
  echo "$LOT;$RUN_ID;bronze_manifeste;hdfs;$(hdfs dfs -du -s "$HDFS_BRONZE/manifeste_bronze.json" | awk '{print $1}')"
  echo "$LOT;$RUN_ID;bronze_$LOT;hdfs;$(hdfs dfs -du -s "$HDFS_BRONZE/$LOT.jsonl" | awk '{print $1}')"
  for dossier in mr1_product_tf mr2_product_tfidf mr3_product_month; do
    echo "$LOT;$RUN_ID;$dossier;hdfs;$(hdfs dfs -du -s "$HDFS_RUN/$dossier" | awk '{print $1}')"
  done
  for fichier in tokens.tsv reviews.tsv; do
    echo "$LOT;$RUN_ID;$fichier;hdfs;$(hdfs dfs -du -s "$HDFS_SILVER/$fichier" | awk '{print $1}')"
  done
  echo "$LOT;$RUN_ID;warehouse;local;$(du -sb "data/warehouse/$LOT" | cut -f1)"
} > "$LOGS/volumes_docker_$LOT.csv"
cat "$TEMPS" "$LOGS/volumes_docker_$LOT.csv"

echo
echo "== Termine. lot=$LOT run=$RUN_ID hdfs=$HDFS_RUN entrepot=data/warehouse/$LOT"
