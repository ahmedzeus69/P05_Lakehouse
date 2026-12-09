package p05;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;
import java.util.Locale;

public class Mr3MonthlyTrends implements Tool {

    public enum Compteur { LIGNE_INVALIDE, NOTE_HORS_BORNES, INCOHERENCE_CLASSES }

    private Configuration conf = Jobs.configuration();

    @Override
    public void setConf(Configuration conf) {
        this.conf = conf;
    }

    @Override
    public Configuration getConf() {
        return conf;
    }

    static String ajouter(String a, String b) {
        String[] x = a.split("\t");
        String[] y = b.split("\t");
        if (x.length != 5 || y.length != 5) {
            return a;
        }
        return (Long.parseLong(x[0]) + Long.parseLong(y[0])) + "\t"
                + (Double.parseDouble(x[1]) + Double.parseDouble(y[1])) + "\t"
                + (Long.parseLong(x[2]) + Long.parseLong(y[2])) + "\t"
                + (Long.parseLong(x[3]) + Long.parseLong(y[3])) + "\t"
                + (Long.parseLong(x[4]) + Long.parseLong(y[4]));
    }

    public static class MoisMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text cle = new Text();
        private final Text valeur = new Text();

        @Override
        protected void map(LongWritable offset, Text ligne, Context context)
                throws IOException, InterruptedException {
            String[] champs = ligne.toString().split("\t");
            if (champs.length < 4) {
                context.getCounter(Compteur.LIGNE_INVALIDE).increment(1);
                return;
            }
            String parent = champs[1];
            String mois = champs[2];
            if (parent.isEmpty() || mois.isEmpty()) {
                context.getCounter(Compteur.LIGNE_INVALIDE).increment(1);
                return;
            }
            double note;
            try {
                note = Double.parseDouble(champs[3]);
            } catch (NumberFormatException e) {
                context.getCounter(Compteur.LIGNE_INVALIDE).increment(1);
                return;
            }
            if (note < 1 || note > 5) {
                context.getCounter(Compteur.NOTE_HORS_BORNES).increment(1);
                return;
            }
            long bas = note < 3 ? 1 : 0;
            long neutre = note == 3 ? 1 : 0;
            long haut = note > 3 ? 1 : 0;
            cle.set(parent + "\t" + mois);
            valeur.set("1\t" + note + "\t" + bas + "\t" + neutre + "\t" + haut);
            context.write(cle, valeur);
        }
    }

    public static class SommeCombiner extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text cle, Iterable<Text> valeurs, Context context)
                throws IOException, InterruptedException {
            String total = null;
            for (Text v : valeurs) {
                total = total == null ? v.toString() : ajouter(total, v.toString());
            }
            if (total != null) {
                context.write(cle, new Text(total));
            }
        }
    }

    public static class MoisReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text cle, Iterable<Text> valeurs, Context context)
                throws IOException, InterruptedException {
            String total = null;
            for (Text v : valeurs) {
                total = total == null ? v.toString() : ajouter(total, v.toString());
            }
            if (total == null) {
                return;
            }
            String[] t = total.split("\t");
            long avis = Long.parseLong(t[0]);
            double somme = Double.parseDouble(t[1]);
            long bas = Long.parseLong(t[2]);
            long neutre = Long.parseLong(t[3]);
            long haut = Long.parseLong(t[4]);
            if (avis == 0 || bas + neutre + haut != avis) {
                context.getCounter(Compteur.INCOHERENCE_CLASSES).increment(1);
                return;
            }
            double moyenne = somme / avis;
            if (moyenne < 1 || moyenne > 5) {
                context.getCounter(Compteur.INCOHERENCE_CLASSES).increment(1);
                return;
            }
            context.write(cle,
                    new Text(avis + "\t" + String.format(Locale.ROOT, "%.4f", moyenne)
                            + "\t" + bas + "\t" + neutre + "\t" + haut));
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage : Mr3MonthlyTrends <entree_reviews> <sortie>");
            return 2;
        }
        Path entree = new Path(args[0]);
        Path sortie = new Path(args[1]);
        Jobs.verifierSortieAbsente(conf, sortie);

        Job job = Jobs.job(conf, "MR3 - tendances mensuelles", Mr3MonthlyTrends.class, entree, sortie);
        job.setMapperClass(MoisMapper.class);
        job.setCombinerClass(SommeCombiner.class);
        job.setReducerClass(MoisReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        int code = Jobs.executer(job);
        System.out.println("rejets MR3 : lignes invalides=" + Jobs.rejets(job, Compteur.LIGNE_INVALIDE)
                + " note hors bornes=" + Jobs.rejets(job, Compteur.NOTE_HORS_BORNES)
                + " classes incoherentes=" + Jobs.rejets(job, Compteur.INCOHERENCE_CLASSES));
        return code;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(Jobs.configuration(), new Mr3MonthlyTrends(), args));
    }
}
