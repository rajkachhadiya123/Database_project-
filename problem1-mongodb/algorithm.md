# Algorithm: NewsRead.java (Reuters Data Cleaning / Transformation)

**Input:** Reuters news file `reut2-009.sgm`
**Output:** MongoDB database `RawDb`, collection `news`, with one document `{ title, body }` per news article

1. **Start.**
2. **Read the file:** Load the full contents of `reut2-009.sgm` into a single string.
3. **Create an empty list** `documents` to hold the processed articles.
4. **Find the next article:** Use the regular expression `<REUTERS[^>]*>(.*?)</REUTERS>` to locate the next article block.
5. **Check:** If no more article blocks are found, go to Step 11.
6. **Extract the title:** Take the text between `<TITLE>` and `</TITLE>` inside the block. If the tag is missing, use an empty string.
7. **Extract the body:** Take the text between `<BODY>` and `</BODY>` inside the block. If the tag is missing, use an empty string.
8. **Clean (transform) the title and body:**
   1. Remove numeric control codes such as `&#2;`, `&#3;` (pattern `&#\d+;`).
   2. Decode HTML entities: `&lt;` → `<`, `&gt;` → `>`, `&quot;` → `"`, `&amp;` → `&`.
   3. Remove the trailing signature word `Reuter` at the end of the text.
   4. Replace every run of whitespace (spaces, tabs, newlines) with a single space and trim both ends.
9. **Create a document** `{ "title": title, "body": body }` and add it to `documents`.
10. **Repeat:** Go back to Step 4 for the next article.
11. **Connect to MongoDB** at `mongodb://localhost:27017` and open database `RawDb`, collection `news`.
12. **Drop the old collection** so that re-running the program does not create duplicate documents.
13. **Insert all documents** using `insertMany(documents)`.
14. **Print** the number of documents stored in `RawDb.news` (1000 for this file).
15. **Close the connection and stop.**

## Result for reut2-009.sgm

| Item | Count |
|---|---|
| Articles found / documents stored | 1000 |
| Articles with no `<TITLE>` (stored with empty title) | 4 |
| Articles with no `<BODY>` (stored with empty body) | 96 |

## Example transformation

**Raw input (inside one `<REUTERS>` block):**

```
<TITLE>ADVANCED MAGNETICS &lt;ADMG> IN AGREEMENT</TITLE>
<BODY>Advanced Magnetics Inc said it
reached a four mln dlrs research and development agreement with
...
 Reuter
&#3;</BODY>
```

**Stored MongoDB document:**

```json
{
  "title": "ADVANCED MAGNETICS <ADMG> IN AGREEMENT",
  "body": "Advanced Magnetics Inc said it reached a four mln dlrs research and development agreement with ..."
}
```
