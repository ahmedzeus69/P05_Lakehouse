package p05;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

public final class Jobs {

    private Jobs() {
    }

    public static Configuration configuration() {
        Configuration conf = new Configuration();
        conf.addResource("mapred-site.xml");
        conf.addResource("yarn-site.xml");
        conf.setIfUnset("mapreduce.framework.name", "local");
        conf.setIfUnset("fs.defaultFS", "file:///");
        conf.setIfUnset("mapreduce.job.reduces", "1");
        return conf;
    }

    public static Job job(Configuration conf, String nom, Class<?> classe, Path entree, Path sortie)
            throws IOException {
        Job job = Job.getInstance(conf, nom);
        job.setJarByClass(classe);
        FileInputFormat.addInputPath(job, entree);
        FileOutputFormat.setOutputPath(job, sortie);
        return job;
    }

    public static void verifierSortieAbsente(Configuration conf, Path sortie) throws IOException {
        if (sortie.getFileSystem(conf).exists(sortie)) {
            throw new IOException("Sortie deja presente : " + sortie + " (utiliser un nouveau run id)");
        }
    }

    public static long rejets(Job job, Enum<?> compteur) throws IOException {
        return job.getCounters().findCounter(compteur).getValue();
    }

    public static int executer(Job job) throws Exception {
        long debut = System.currentTimeMillis();
        boolean ok = job.waitForCompletion(true);
        long duree = System.currentTimeMillis() - debut;
        System.out.printf("[%s] termine en %d ms - succes=%s%n", job.getJobName(), duree, ok);
        return ok ? 0 : 1;
    }
}
