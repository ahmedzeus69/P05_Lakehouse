package p05;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;
import java.util.Locale;

/**
 * MR2 - TF-IDF distribue : poids lexicaux des produits.
 *
 * Entree (sortie de MR1) : parent_asin \t term \t tf_raw
 * Mapper   : (term, (parent_asin, tf_raw))
 * Shuffle  : toutes les frequences d'un meme terme sont regroupees
 * Reducer  : df(term) = nombre de produits distincts, puis
 *            tfidf = (1 + ln(tf_raw)) * ln((N + 1) / (df + 1))
 * Sortie   : parent_asin \t term \t tf_raw \t df \t N \t tfidf
 *
 * N (nombre de produits representes par au moins un avis valide) n'est pas
 * calcule ici : il est produit par la preparation et passe en parametre
 * (-Dp05.n=...), pour rester verifiable et reproductible (section 8.2).
 */
public class Mr2TfIdf implements Tool {

    public static final String CLE_N = "p05.n";

    private Configuration conf = Jobs.configuration();

    @Override
    public void setConf(Configuration conf) {
        this.conf = conf;
    }

    @Override
    public Configuration getConf() {
        return conf;
    }

    public static class TermeMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text terme = new Text();
        private final Text valeur = new Text();

        @Override
        protected void map(LongWritable offset, Text ligne, Context context)
                throws IOException, InterruptedException {
            String[] champs = ligne.toString().split("\t");
            if (champs.length != 3) {
                return;
            }
            try {
                Integer.parseInt(champs[2]);
            } catch (NumberFormatException e) {
                return;
            }
            terme.set(champs[1]);
            valeur.set(champs[0] + "\t" + champs[2]);
            context.write(terme, valeur);
        }
    }

    public static class TfIdfReducer extends Reducer<Text, Text, Text, Text> {
        private double n;

        @Override
        protected void setup(Context context) {
            n = context.getConfiguration().getDouble(CLE_N, -1);
        }

        @Override
        protected void reduce(Text terme, Iterable<Text> valeurs, Context context)
                throws IOException, InterruptedException {
            if (n <= 0) {
                throw new IllegalStateException("Parametre -D" + CLE_N + " manquant ou invalide");
            }
            // un seul passage : on stocke les couples (produit, tf) de ce terme
            java.util.List<String[]> couples = new java.util.ArrayList<>();
            java.util.Set<String> produits = new java.util.HashSet<>();
            for (Text v : valeurs) {
                String[] c = v.toString().split("\t");
                couples.add(c);
                produits.add(c[0]);
            }
            int df = produits.size();
            if (df < 1 || df > n) {
                return; // 1 <= df <= N attendu
            }
            double idf = Math.log((n + 1.0) / (df + 1.0));
            for (String[] c : couples) {
                int tf = Integer.parseInt(c[1]);
                double tfidf = (1.0 + Math.log(tf)) * idf;
                if (Double.isNaN(tfidf) || Double.isInfinite(tfidf)) {
                    continue; // aucun poids NaN / infini en sortie
                }
                context.write(
                        new Text(c[0]),
                        new Text(terme.toString() + "\t" + tf + "\t" + df + "\t" + (long) n + "\t"
                                + String.format(Locale.ROOT, "%.6f", tfidf)));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage : Mr2TfIdf -D" + CLE_N + "=<nb produits> <sortie_mr1> <sortie>");
            return 2;
        }
        Path entree = new Path(args[0]);
        Path sortie = new Path(args[1]);
        Jobs.verifierSortieAbsente(conf, sortie);

        Job job = Jobs.job(conf, "MR2 - TF-IDF par produit", Mr2TfIdf.class, entree, sortie);
        job.setMapperClass(TermeMapper.class);
        job.setReducerClass(TfIdfReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        return Jobs.executer(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(Jobs.configuration(), new Mr2TfIdf(), args));
    }
}
