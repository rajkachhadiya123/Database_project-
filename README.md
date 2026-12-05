# CSCI 5408: Reuters News Data Processing

Assignment work on the Reuters-21578 file `reut2-009.sgm` (1000 news articles).

| Folder | Task |
|---|---|
| `problem1-mongodb/` | Read the TITLE and BODY of each article with Java, clean them, and store each article as a document in MongoDB (`RawDb.news`) |
| `problem2-spark/` | Count the frequency of unique words (stop words removed) with a Java Apache Spark job on a GCP Dataproc cluster |

## Problem 1: Java → MongoDB
Requires Java 17+, MongoDB on `localhost:27017`, and the MongoDB Java driver jars
(`mongodb-driver-sync`, `mongodb-driver-core`, `bson`, version 5.2.1) in a `lib/` folder at the repo root.

Run from the repo root (the program reads `reut2-009.sgm` from the current folder):
```
javac -cp "lib/*" -d problem1-mongodb problem1-mongodb/NewsRead.java
java -cp "lib/*;problem1-mongodb" NewsRead
```
Result: 1000 documents in `RawDb.news`. The folder also has the algorithm, the flowchart, screenshots, the data dump (`RawDb_news.json`) and the report PDF.

## Problem 2: Spark word count on GCP
`problem2-spark/` is a Maven project (Spark 3.5, Java 11 target). Build it with `mvn package`, then submit to Dataproc:
```
gcloud dataproc jobs submit spark --cluster=<cluster> --region=<region> --class=WordCount \
  --jars=gs://<bucket>/jars/spark-wordcount.jar -- gs://<bucket>/input/reut2-009.sgm gs://<bucket>/output/wordcount
```
Only TITLE + BODY text is counted. English stop words are removed with Spark MLlib's `StopWordsRemover` list.

Results (`output/word_frequencies.tsv`):
- 9,416 unique words (82,995 words after removing stop words)
- Highest frequency: **said** (2,726)
- Lowest frequency: **1**, shared by 3,632 words (e.g. *aaa*, *abandoned*, *abolish*)
