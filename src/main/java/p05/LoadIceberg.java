package p05;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Integration Lakehouse : les sorties texte des jobs MapReduce sont chargees
 * dans de vraies tables Apache Iceberg (format de table transactionnel :
 * metadata JSON + manifestes Avro + fichiers Parquet versionnes).
 *
 * MapReduce ne sait pas ecrire Iceberg : c'est ce chargeur (API Java Iceberg,
 * iceberg-core) qui joue le role du "moteur compatible Iceberg" demande dans
 * le cahier des charges. Les requetes SQL sont faites ensuite avec DuckDB.
 *
 * Usage :
 *   java -cp p05-jobs.jar p05.LoadIceberg --silver <dir> --gold <dir> --warehouse <dir> [--show]
 */
public final class LoadIceberg {

    private static final String CATALOGUE = "p05";

    /* ------------------------- schemas des tables ------------------------- */

    private static final Schema REVIEWS = new Schema(
            Types.NestedField.required(1, "review_key", Types.StringType.get()),
            Types.NestedField.required(2, "parent_asin", Types.StringType.get()),
            Types.NestedField.required(3, "month", Types.StringType.get()),
            Types.NestedField.required(4, "rating", Types.DoubleType.get()),
            Types.NestedField.optional(5, "n_tokens", Types.IntegerType.get()));

    private static final Schema PRODUCT_TERMS = new Schema(
            Types.NestedField.required(1, "parent_asin", Types.StringType.get()),
            Types.NestedField.required(2, "term", Types.StringType.get()),
            Types.NestedField.required(3, "tf_raw", Types.IntegerType.get()),
            Types.NestedField.required(4, "df", Types.IntegerType.get()),
            Types.NestedField.required(5, "n_products", Types.IntegerType.get()),
            Types.NestedField.required(6, "tfidf", Types.DoubleType.get()));

    private static final Schema PRODUCT_MONTH = new Schema(
            Types.NestedField.required(1, "parent_asin", Types.StringType.get()),
            Types.NestedField.required(2, "month", Types.StringType.get()),
            Types.NestedField.required(3, "reviews", Types.LongType.get()),
            Types.NestedField.required(4, "avg_rating", Types.DoubleType.get()),
            Types.NestedField.required(5, "low", Types.LongType.get()),
            Types.NestedField.required(6, "neutral", Types.LongType.get()),
            Types.NestedField.required(7, "high", Types.LongType.get()));

    private LoadIceberg() {
    }

    /* ---------------------------- outils ---------------------------------- */

    private interface Fabrique<T> {
        T depuis(String[] champs);
    }

    /**
     * Chemin local sous forme "file:/C:/..." NON encodee : un chemin encode
     * (%20 pour les espaces) ne serait pas relu correctement par Hadoop.
     */
    private static String emplacement(File fichier) {
        return "file:" + fichier.toURI().getPath();
    }

    /**
     * Ecrit un fichier Parquet dans le repertoire data/ de la table, puis
     * l'ajoute comme nouveau snapshot (append) : c'est l'ecriture Iceberg.
     */
    private static <T> long charger(Table table, File dossierTable, String nomFichier,
                                    File source, Fabrique<Object[]> fabrique) throws IOException {
        File dossierData = new File(dossierTable, "data");
        if (!dossierData.mkdirs() && !dossierData.isDirectory()) {
            throw new IOException("Impossible de creer " + dossierData);
        }
        File parquet = new File(dossierData, nomFichier + ".parquet");
        Schema schema = table.schema();
        long lignes = 0;

        try (BufferedReader lecteur = new BufferedReader(new FileReader(source));
             FileAppender<GenericRecord> appender = Parquet.write(Files.localOutput(parquet))
                     .schema(schema)
                     .createWriterFunc(GenericParquetWriter::buildWriter)
                     .overwrite()
                     .build()) {
            String ligne;
            while ((ligne = lecteur.readLine()) != null) {
                if (ligne.isBlank()) {
                    continue;
                }
                Object[] champs = fabrique.depuis(ligne.split("\t"));
                if (champs == null) {
                    continue;
                }
                GenericRecord enregistrement = GenericRecord.create(schema);
                for (int i = 0; i < champs.length; i++) {
                    enregistrement.set(i, champs[i]);
                }
                appender.add(enregistrement);
                lignes++;
            }
        }

        if (lignes == 0) {
            return 0;
        }
        DataFile fichier = DataFiles.builder(table.spec())
                .withPath(emplacement(parquet))
                .withFileSizeInBytes(parquet.length())
                .withRecordCount(lignes)
                .build();
        AppendFiles append = table.newAppend();
        append.appendFile(fichier);
        append.commit();
        return lignes;
    }

    private static Table recreer(HadoopTables tables, String emplacement, Schema schema, Configuration conf) {
        if (tables.exists(emplacement)) {
            tables.dropTable(emplacement);
            System.out.println("   (ancienne version de la table supprimee : " + emplacement + ")");
        }
        Map<String, String> proprietes = new HashMap<>();
        proprietes.put("write.format.default", "parquet");
        proprietes.put("write.parquet.compression-codec", "snappy");
        return tables.create(schema, PartitionSpec.unpartitioned(), proprietes, emplacement);
    }

    /* ------------------------- programme principal ------------------------ */

    public static void main(String[] args) throws Exception {
        Map<String, String> options = new HashMap<>();
        boolean afficher = false;
        for (int i = 0; i < args.length; i++) {
            if ("--show".equals(args[i])) {
                afficher = true;
            } else if (args[i].startsWith("--") && i + 1 < args.length) {
                options.put(args[i].substring(2), args[++i]);
            }
        }
        File silver = new File(options.getOrDefault("silver", "data/silver/dev"));
        File gold = new File(options.getOrDefault("gold", "data/gold/dev"));
        File warehouse = new File(options.getOrDefault("warehouse", "data/warehouse"));

        Configuration conf = Jobs.configuration();
        // L'entrepot Iceberg reste sur le disque local (volume monte), meme
        // quand les jobs MapReduce tournent sur HDFS/YARN dans Docker :
        // les tables sont donc ecrites en "file:/..." et non en "hdfs://".
        conf.set("fs.defaultFS", "file:///");
        conf.set("mapreduce.framework.name", "local");
        HadoopTables tables = new HadoopTables(conf);

        File dossierReviews = new File(new File(new File(warehouse, CATALOGUE), "silver"), "reviews");
        File dossierTerms = new File(new File(new File(warehouse, CATALOGUE), "gold"), "product_terms");
        File dossierMois = new File(new File(new File(warehouse, CATALOGUE), "gold"), "product_month_metrics");
        for (File d : new File[]{dossierReviews, dossierTerms, dossierMois}) {
            d.getParentFile().mkdirs();
        }

        System.out.println("== Chargement des sorties MapReduce dans Apache Iceberg");
        System.out.println("   entrepot (warehouse) : " + warehouse.getAbsolutePath());

        System.out.println("\n-- table " + CATALOGUE + ".silver.reviews");
        Table reviews = recreer(tables, emplacement(dossierReviews), REVIEWS, conf);
        long nReviews = charger(reviews, dossierReviews, "reviews", new File(silver, "reviews.tsv"),
                c -> c.length < 4 ? null : new Object[]{
                        c[0], c[1], c[2], Double.parseDouble(c[3]),
                        c.length > 4 ? Integer.parseInt(c[4]) : null});
        System.out.println("   " + nReviews + " lignes ecrites");

        System.out.println("\n-- table " + CATALOGUE + ".gold.product_terms");
        Table terms = recreer(tables, emplacement(dossierTerms), PRODUCT_TERMS, conf);
        long nTerms = charger(terms, dossierTerms, "product_terms", new File(gold, "mr2_product_tfidf.tsv"),
                c -> c.length != 6 ? null : new Object[]{
                        c[0], c[1], Integer.parseInt(c[2]), Integer.parseInt(c[3]),
                        Integer.parseInt(c[4]), Double.parseDouble(c[5])});
        System.out.println("   " + nTerms + " lignes ecrites");

        System.out.println("\n-- table " + CATALOGUE + ".gold.product_month_metrics");
        Table mois = recreer(tables, emplacement(dossierMois), PRODUCT_MONTH, conf);
        long nMois = charger(mois, dossierMois, "product_month_metrics", new File(gold, "mr3_product_month.tsv"),
                c -> c.length != 7 ? null : new Object[]{
                        c[0], c[1], Long.parseLong(c[2]), Double.parseDouble(c[3]),
                        Long.parseLong(c[4]), Long.parseLong(c[5]), Long.parseLong(c[6])});
        System.out.println("   " + nMois + " lignes ecrites");

        if (afficher) {
            System.out.println("\n== Contenu du catalogue Iceberg");
            afficherTable(tables, emplacement(dossierReviews));
            afficherTable(tables, emplacement(dossierTerms));
            afficherTable(tables, emplacement(dossierMois));
        }
        System.out.println("\nTermine.");
    }

    private static void afficherTable(HadoopTables tables, String emplacement) throws IOException {
        Table table = tables.load(emplacement);
        int snapshots = 0;
        for (Snapshot ignore : table.snapshots()) {
            snapshots++;
        }
        long fichiers = 0;
        try (CloseableIterable<org.apache.iceberg.FileScanTask> taches = table.newScan().planFiles()) {
            for (org.apache.iceberg.FileScanTask tache : taches) {
                fichiers++;
            }
        }
        System.out.println("\n-- " + emplacement.replace('\\', '/'));
        System.out.println("   emplacement     : " + table.location().replace('\\', '/'));
        System.out.println("   snapshots       : " + snapshots);
        System.out.println("   fichiers Parquet: " + fichiers);
        long lignes = 0;
        StringBuilder exemples = new StringBuilder();
        try (CloseableIterable<Record> lecture = IcebergGenerics.read(table).build()) {
            for (Record r : lecture) {
                if (lignes < 3) {
                    StringBuilder ligne = new StringBuilder("      ");
                    for (int i = 0; i < r.size(); i++) {
                        ligne.append(table.schema().columns().get(i).name()).append('=')
                                .append(r.get(i)).append("  ");
                    }
                    exemples.append(ligne).append('\n');
                }
                lignes++;
            }
        }
        System.out.println("   lignes          : " + lignes);
        System.out.print(exemples);
    }
}
