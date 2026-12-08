#!/usr/bin/env bash
# =====================================================================
# P05 - Pipeline complet : preparation -> MR1 -> MR2 -> MR3 -> Iceberg
#
# Usage : bash scripts/03_run_pipeline.sh [dev|validation] [--fresh]
#   --fresh : supprime d'abord les sorties du lot (nouveau run explicite)
#
# Sur un cluster Hadoop classique, les memes jars se lancent avec :
#   hadoop jar p05-jobs.jar p05.Mr1TermFrequencies /p05/silver/tokens /p05/gold/mr1
# (ici le mode local de Hadoop est utilise : aucun cluster n'est necessaire)
# =====================================================================
set -euo pipefail

LOT="${1:-dev}"
FRESH="${2:-}"
RACINE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$RACINE"

PYTHON="${PYTHON:-py -3}"
JAR="target/p05-jobs.jar"
# Sous Windows, Hadoop a besoin de winutils.exe (binaire de support du systeme
# de fichiers local). Sous Linux / sur un cluster, cette partie est ignoree.
if [ -d ".tools/hadoop-winutils/bin" ]; then
  export HADOOP_HOME="$(pwd)/.tools/hadoop-winutils"
  export PATH="$(pwd)/.tools/hadoop-winutils/bin:$PATH"
fi
# chemin Windows absolu au format URI, compris par Hadoop sous Git Bash
BASE="file:///$(pwd -W 2>/dev/null || pwd)"
GOLD="data/gold/$LOT"
SILVER="data/silver/$LOT"
LOGS="data/logs"
mkdir -p "$LOGS" "$GOLD"

if [ "$FRESH" = "--fresh" ]; then
  echo "== Nouveau run : suppression explicite de $GOLD"
  rm -rf "$GOLD"
fi

echo "== 1/6 Preparation silver du lot '$LOT'"
$PYTHON scripts/02_prepare_silver.py --lot "$LOT"
N=$($PYTHON -c "import json;print(json.load(open('$SILVER/manifeste_silver.json'))['N_produits_pour_idf'])")
echo "   N (produits pour l'IDF) = $N"

echo "== 2/6 MR1 - frequences lexicales par produit"
DEBUT=$SECONDS
java -cp "$JAR" p05.Mr1TermFrequencies \
  "$BASE/$SILVER/tokens.tsv" "$BASE/$GOLD/mr1_product_tf"
echo "   MR1 : $((SECONDS-DEBUT)) s"

echo "== 3/6 MR2 - TF-IDF (depend de MR1)"
DEBUT=$SECONDS
java -cp "$JAR" p05.Mr2TfIdf -Dp05.n="$N" \
  "$BASE/$GOLD/mr1_product_tf" "$BASE/$GOLD/mr2_product_tfidf"
echo "   MR2 : $((SECONDS-DEBUT)) s"

echo "== 4/6 MR3 - tendances mensuelles (independant de MR1/MR2)"
DEBUT=$SECONDS
java -cp "$JAR" p05.Mr3MonthlyTrends \
  "$BASE/$SILVER/reviews.tsv" "$BASE/$GOLD/mr3_product_month"
echo "   MR3 : $((SECONDS-DEBUT)) s"

echo "== 5/6 Copie des sorties HDFS-like vers des fichiers TSV plats"
for couple in "mr1_product_tf:mr1_product_tf.tsv" "mr2_product_tfidf:mr2_product_tfidf.tsv" \
               "mr3_product_month:mr3_product_month.tsv"; do
  dossier="${couple%%:*}"; fichier="${couple##*:}"
  cat "$GOLD/$dossier"/part-* > "$GOLD/$fichier"
  echo "   $fichier : $(wc -l < "$GOLD/$fichier") lignes"
done

echo "== 6/6 Chargement dans Apache Iceberg"
java -cp "$JAR" p05.LoadIceberg --silver "$SILVER" --gold "$GOLD" \
  --warehouse "data/warehouse/$LOT" --show

echo "== Mesures (F10) : temps et volumes"
{
  echo "lot;etape;secondes;octets"
  for dossier in mr1_product_tf mr2_product_tfidf mr3_product_month; do
    echo "$LOT;$dossier;;$(du -sb "$GOLD/$dossier" | cut -f1)"
  done
  echo "$LOT;silver_tokens;;$(du -sb "$SILVER/tokens.tsv" | cut -f1)"
  echo "$LOT;warehouse;;$(du -sb "data/warehouse/$LOT" | cut -f1)"
} > "$LOGS/volumes_$LOT.csv"

echo "== Termine. Lot=$LOT  sorties=$GOLD  warehouse=data/warehouse/$LOT"
