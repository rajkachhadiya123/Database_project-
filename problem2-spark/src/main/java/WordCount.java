import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.ml.feature.StopWordsRemover;
import scala.Tuple2;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * WordCount - counts the frequency of every unique word in the Reuters file
 * reut2-009.sgm using Apache Spark.
 *
 * Only the text inside <TITLE> and <BODY> of each <REUTERS> article is counted,
 * so SGML tags and codes are not treated as words. English stop words are removed
 * using the stop-words list from the Spark MLlib library (StopWordsRemover).
 *
 * Usage: WordCount <input file> [output folder]
 */
public class WordCount {

    private static final Pattern ARTICLE = Pattern.compile("<REUTERS[^>]*>(.*?)</REUTERS>", Pattern.DOTALL);
    private static final Pattern TITLE = Pattern.compile("<TITLE>(.*?)</TITLE>", Pattern.DOTALL);
    private static final Pattern BODY = Pattern.compile("<BODY>(.*?)</BODY>", Pattern.DOTALL);

    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("Usage: WordCount <input file> [output folder]");
            System.exit(1);
        }
        String input = args[0];
        String output = args.length > 1 ? args[1] : null;

        SparkConf conf = new SparkConf().setAppName("Reuters Word Frequency Count");
        if (!conf.contains("spark.master")) {
            conf.setMaster("local[*]"); // allows a local test run; on Dataproc the cluster sets the master
        }

        try (JavaSparkContext sc = new JavaSparkContext(conf)) {
            sc.setLogLevel("WARN");

            // Stop words from the Spark MLlib library, shared with all executors
            Set<String> stopWords = new HashSet<>(Arrays.asList(StopWordsRemover.loadDefaultStopWords("english")));
            stopWords.add("reuter"); // signature word at the end of every article
            Broadcast<Set<String>> stop = sc.broadcast(stopWords);

            // Step 1: read the file and extract the TITLE + BODY text of every article
            JavaRDD<String> articles = sc.wholeTextFiles(input).values().flatMap(WordCount::extractArticles);

            // Step 2: split into lowercase words and remove stop words
            JavaRDD<String> words = articles
                    .flatMap(text -> Arrays.asList(text.toLowerCase().split("[^a-z]+")).iterator())
                    .filter(w -> w.length() > 1 && !stop.value().contains(w));

            // Step 3: frequency count (map each word to 1, then add up the 1s per word)
            JavaPairRDD<String, Integer> counts = words
                    .mapToPair(w -> new Tuple2<>(w, 1))
                    .reduceByKey(Integer::sum)
                    .cache();

            // Step 4: sort by frequency (highest first), ties alphabetically
            JavaRDD<Tuple2<String, Integer>> sorted = counts
                    .map(t -> t)
                    .sortBy(t -> String.format("%07d %s", 9_999_999 - t._2, t._1), true, 1);

            if (output != null) {
                sorted.map(t -> t._1 + "\t" + t._2).coalesce(1).saveAsTextFile(output);
            }

            printSummary(articles.count(), words.count(), counts, sorted);
        }
    }

    /** Returns the cleaned "title body" text of every <REUTERS> article in the file. */
    private static java.util.Iterator<String> extractArticles(String content) {
        List<String> texts = new ArrayList<>();
        Matcher article = ARTICLE.matcher(content);
        while (article.find()) {
            String block = article.group(1);
            texts.add(clean(extract(TITLE, block) + " " + extract(BODY, block)));
        }
        return texts.iterator();
    }

    private static String extract(Pattern tag, String block) {
        Matcher m = tag.matcher(block);
        return m.find() ? m.group(1) : "";
    }

    /** Removes SGML control codes and decodes HTML entities. */
    private static String clean(String text) {
        return text.replaceAll("&#\\d+;", " ")
                .replace("&lt;", "<").replace("&gt;", ">")
                .replace("&quot;", "\"").replace("&amp;", "&");
    }

    private static void printSummary(long articles, long totalWords, JavaPairRDD<String, Integer> counts,
                                     JavaRDD<Tuple2<String, Integer>> sorted) {
        long unique = counts.count();
        int max = counts.values().reduce(Math::max);
        int min = counts.values().reduce(Math::min);
        List<String> maxWords = counts.filter(t -> t._2 == max).keys().collect();
        long minCount = counts.filter(t -> t._2 == min).count();
        List<String> minSample = counts.filter(t -> t._2 == min).keys()
                .sortBy(w -> w, true, 1).take(15);

        System.out.println("=================== WORD FREQUENCY SUMMARY ===================");
        System.out.println("Articles processed            : " + articles);
        System.out.println("Total words (no stop words)   : " + totalWords);
        System.out.println("Unique words                  : " + unique);
        System.out.println("Highest frequency             : " + maxWords + " = " + max);
        System.out.println("Lowest frequency              : " + min + " (" + minCount + " words), e.g. " + minSample);
        System.out.println("---------------- Top 20 words ----------------");
        for (Tuple2<String, Integer> t : sorted.take(20)) {
            System.out.printf("%-20s %d%n", t._1, t._2);
        }
        System.out.println("==============================================================");
    }
}
