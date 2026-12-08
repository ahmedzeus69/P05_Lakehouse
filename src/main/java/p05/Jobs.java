package p05;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

/**
 * Petite classe utilitaire partagee par les trois jobs.
 * Elle fixe des valeurs par defaut pour pouvoir tourner sur un poste portable
 * (Hadoop en mode local, sans cluster) tout en restant compatible avec un vrai
 * cluster HDFS/YARN : une valeur deja fournie par -D ou core-site.xml n'est
 * jamais ecrasee.
 */
public final class Jobs {

    private Jobs() {
    }

    public static Configuration configuration() {
        Configuration conf = new Configuration();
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

    /** Aucun ecrasement silencieux : on refuse de reutiliser un repertoire. */
    public static void verifierSortieAbsente(Configuration conf, Path sortie) throws IOException {
        if (sortie.getFileSystem(conf).exists(sortie)) {
            throw new IOException("Le repertoire de sortie existe deja : " + sortie
                    + " (choisir un nouvel identifiant de run)");
        }
    }

    public static int executer(Job job) throws Exception {
        long debut = System.currentTimeMillis();
        boolean ok = job.waitForCompletion(true);
        long duree = System.currentTimeMillis() - debut;
        System.out.printf("%n[%s] termine en %d ms - succes=%s%n", job.getJobName(), duree, ok);
        return ok ? 0 : 1;
    }
}
