import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * NewsRead - reads the Reuters news file (reut2-009.sgm), extracts the
 * TITLE and BODY of every article, cleans the text, and stores each
 * article as one document in the MongoDB database "RawDb".
 */
public class NewsRead {

    private static final String FILE_NAME = "reut2-009.sgm";
    private static final String MONGO_URI = "mongodb://localhost:27017";
    private static final String DB_NAME = "RawDb";
    private static final String COLLECTION_NAME = "news";

    // One article = everything between <REUTERS ...> and </REUTERS>
    private static final Pattern ARTICLE = Pattern.compile("<REUTERS[^>]*>(.*?)</REUTERS>", Pattern.DOTALL);
    private static final Pattern TITLE = Pattern.compile("<TITLE>(.*?)</TITLE>", Pattern.DOTALL);
    private static final Pattern BODY = Pattern.compile("<BODY>(.*?)</BODY>", Pattern.DOTALL);

    public static void main(String[] args) throws IOException {
        // Step 1: read the whole file into one string
        // (ISO-8859-1 so any odd byte in the old file never breaks reading)
        String content = Files.readString(Path.of(FILE_NAME), StandardCharsets.ISO_8859_1);

        // Step 2: split into articles and build one document per article
        List<Document> documents = new ArrayList<>();
        Matcher article = ARTICLE.matcher(content);
        while (article.find()) {
            String block = article.group(1);
            String title = clean(extract(TITLE, block));
            String body = clean(extract(BODY, block));
            documents.add(new Document("title", title).append("body", body));
        }
        System.out.println("Articles found in file: " + documents.size());

        // Step 3: store all documents in MongoDB
        try (MongoClient client = MongoClients.create(MONGO_URI)) {
            MongoDatabase db = client.getDatabase(DB_NAME);
            MongoCollection<Document> collection = db.getCollection(COLLECTION_NAME);

            collection.drop(); // start fresh so re-running does not create duplicates
            if (!documents.isEmpty()) {
                collection.insertMany(documents);
            }
            System.out.println("Documents stored in " + DB_NAME + "." + COLLECTION_NAME + ": "
                    + collection.countDocuments());
        }
    }

    /** Returns the text inside the first match of the tag, or "" if the tag is missing. */
    private static String extract(Pattern tag, String block) {
        Matcher m = tag.matcher(block);
        return m.find() ? m.group(1) : "";
    }

    /** Cleans/transforms raw SGML text into plain readable text. */
    private static String clean(String text) {
        return text
                .replaceAll("&#\\d+;", "")       // remove control codes such as &#3;
                .replace("&lt;", "<")             // decode HTML entities
                .replace("&gt;", ">")
                .replace("&quot;", "\"")
                .replace("&amp;", "&")
                .replaceAll("\\s*Reuter\\s*$", "") // drop the trailing "Reuter" signature
                .replaceAll("\\s+", " ")           // collapse newlines/extra spaces
                .trim();
    }
}
