package p05;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;

/**
 * MR1 - Frequences lexicales distribuees par produit.
 *
 * Entree (silver) : review_key \t parent_asin \t token1 token2 token3 ...
 * Mapper          : ((parent_asin, term), 1)
 * Combiner        : somme locale des 1 (operation associative et commutative)
 * Reducer         : somme globale -> tf_raw
 * Sortie          : parent_asin \t term \t tf_raw
 *
 * Le "document" du TF-IDF est l'ensemble des avis d'un produit (parent_asin),
 * conformement au cahier des charges (section 6.3).
 */
public class Mr1TermFrequencies implements Tool {

    private Configuration conf = Jobs.configuration();

    @Override
    public void setConf(Configuration conf) {
        this.conf = conf;
    }

    @Override
    public Configuration getConf() {
        return conf;
    }

    public static class TokenMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable UN = new IntWritable(1);
        private final Text cle = new Text();

        @Override
        protected void map(LongWritable offset, Text ligne, Context context)
                throws IOException, InterruptedException {
            String[] champs = ligne.toString().split("\t");
            if (champs.length < 3) {
                return; // ligne invalide : ignoree (comptee par la preparation)
            }
            String parent = champs[1];
            for (String terme : champs[2].split(" ")) {
                if (terme.isEmpty()) {
                    continue;
                }
                cle.set(parent + "\t" + terme);
                context.write(cle, UN);
            }
        }
    }

    public static class SommeCombiner extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        protected void reduce(Text cle, Iterable<IntWritable> valeurs, Context context)
                throws IOException, InterruptedException {
            int somme = 0;
            for (IntWritable v : valeurs) {
                somme += v.get();
            }
            context.write(cle, new IntWritable(somme));
        }
    }

    public static class SommeReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        protected void reduce(Text cle, Iterable<IntWritable> valeurs, Context context)
                throws IOException, InterruptedException {
            int somme = 0;
            for (IntWritable v : valeurs) {
                if (v.get() > 0) { // on ignore les valeurs impossibles
                    somme += v.get();
                }
            }
            if (somme > 0) {
                context.write(cle, new IntWritable(somme));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage : Mr1TermFrequencies <entree_tokens> <sortie>");
            return 2;
        }
        Path entree = new Path(args[0]);
        Path sortie = new Path(args[1]);
        Jobs.verifierSortieAbsente(conf, sortie);

        Job job = Jobs.job(conf, "MR1 - frequences par produit", Mr1TermFrequencies.class, entree, sortie);
        job.setMapperClass(TokenMapper.class);
        job.setCombinerClass(SommeCombiner.class);
        job.setReducerClass(SommeReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        return Jobs.executer(job);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(Jobs.configuration(), new Mr1TermFrequencies(), args));
    }
}
