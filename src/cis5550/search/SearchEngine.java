package cis5550.search;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.tools.KeyEncoder;
import cis5550.webserver.Server;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLDecoder;
import cis5550.external.PorterStemmer;
import java.util.*;

public class SearchEngine {

    private static int WINDOW_SIZE = 5;

    private static int MAX_FREQ = 3;
    private static KVSClient client;

    private static double corpusSize;
    private static int MAX_CHARS = 20000;
    public static void main(String[] args) throws IOException {
        int portNum = Integer.valueOf(args[0]);
        client = new KVSClient(args[1]);
        corpusSize = Double.valueOf(new String(client.get("pt-summary", "pageNum", "value")));
        Server.port(portNum);
        Server.staticFiles.location("staticFiles");
        registerRoutes();
    }

    private static String getSearchResult(String query) throws Exception{
        String outputTableName = Hasher.hash(query);
        if (client.existsRow(outputTableName, "0"))
            return outputTableName;

        String queryWithoutPunc = query.replaceAll("[\\p{Punct}]", " ");
        String[] searchTerms = queryWithoutPunc.split(" ");
        PorterStemmer stemmer = new PorterStemmer();
        Map<String, Double> l2Square = new HashMap<>();
        Map<String, Double> tfIdfBeforeNorm = new HashMap<>();
        Map<String, Integer> numSearchTerms = new HashMap<>();
        Map<String, String> wordLocs = new HashMap<>();
        Map<String, Double> allPageRanks = new HashMap<>();
        for (String s : searchTerms) {
            if (s.isEmpty())
                continue;
            stemmer.add(s.toCharArray(), s.length());
            stemmer.stem();
            s = stemmer.toString();
            // TODO: getting all the rows can be parallelized
            Row indexRow = client.getRow("pt-invertIndex", KeyEncoder.encode(s));
            String allInfo = indexRow.get("acc");
            int firstColonIdx = allInfo.indexOf(":");
            double documentFreq = Double.valueOf(allInfo.substring(0, firstColonIdx));
            boolean truncated = false;
            if (allInfo.length() > MAX_CHARS) {
                allInfo = allInfo.substring(firstColonIdx + 1, MAX_CHARS);
                truncated = true;
            }  else {
                allInfo = allInfo.substring(firstColonIdx + 1);
            }

            String[] linkInfoArr = allInfo.split(",");
            int endIdx = truncated ? linkInfoArr.length - 1 : linkInfoArr.length;
            for (int i = 0; i < endIdx; i++) {
                String linkAndAttributes = linkInfoArr[i];
                String[] attributes = linkAndAttributes.split(":");
                String linkId = attributes[0];
                Double pageRank = Double.valueOf(attributes[1]);
                double termFreq = Double.valueOf(attributes[2]);
                String loc = attributes[3];
                Double idf = Math.log(corpusSize / documentFreq);

                if (!tfIdfBeforeNorm.containsKey(linkId)) {
                    tfIdfBeforeNorm.put(linkId, 0.0);
                    l2Square.put(linkId, 0.0);
                    allPageRanks.put(linkId, pageRank);
                    numSearchTerms.put(linkId, 0);
                }
                // update tfidf
                Double currentTfIdf = tfIdfBeforeNorm.get(linkId);
                currentTfIdf += termFreq * idf;
                tfIdfBeforeNorm.put(linkId, currentTfIdf);

                // update l2square
                Double currentL2Square = l2Square.get(linkId);
                currentL2Square += termFreq * termFreq;
                tfIdfBeforeNorm.put(linkId, currentTfIdf);
                l2Square.put(linkId, currentL2Square);

                // no need to update pageranks
                // update numSearch Terms
                numSearchTerms.put(linkId, numSearchTerms.get(linkId) + 1);

                // update wordLoc
                if (!wordLocs.containsKey(linkId)) {
                    wordLocs.put(linkId, loc);
                } else {
                    wordLocs.put(linkId, wordLocs.get(linkId) + " " + loc);
                }

            }

        }
        Map<String, Double> finalScore = new HashMap<>();
        for (String linkId : tfIdfBeforeNorm.keySet()) {
            double score = tfIdfBeforeNorm.get(linkId) / Math.sqrt(l2Square.get(linkId)) * allPageRanks.get(linkId) * numSearchTerms.get(linkId);
            finalScore.put(linkId, score);
        }

        String[] allDocs = finalScore.keySet().toArray(new String[0]);
        Arrays.sort(allDocs, new Comparator<String>() {
            @Override
            public int compare(String o1, String o2) {
                if (finalScore.get(o1) < finalScore.get(o2))
                    return 1;

                if (finalScore.get(o2) < finalScore.get(o1))
                    return -1;

                return 0;
            }
        });


        int rank = 1;
        Row r;
        r = new Row("0");
        r.put("value", String.valueOf(allDocs.length));
        client.putRow(outputTableName, r);
        for (String doc : allDocs) {
            r = new Row(String.valueOf(rank));
            r.put("value", doc + "," + finalScore.get(doc) + "," + wordLocs.get(doc));
            client.putRow(outputTableName, r);
            rank ++;
        }
        return outputTableName;
    }

    public static void registerRoutes() {
        Server.get("/search", (req, res)->{
            String encodedQuery = req.queryParams("query");
            // set up the value of starting row and end row
            int defaultOffSet = 10;
            String startRow = req.queryParams("start");
            if (startRow == null)
                startRow = "1";
            String endRow = req.queryParams("end");
            if (endRow == null)
                endRow = String.valueOf(Integer.valueOf(startRow) + defaultOffSet - 1);
            String query = URLDecoder.decode(encodedQuery);
            Map<String, Double> score = new HashMap<>();
            String outputTable = getSearchResult(query);

            // read in the number of search results
            Row r;
            r = client.getRow(outputTable, "0");
            int numObs = Integer.valueOf(r.get("value"));

            // adjust the value of start row and end row if they fall outside the normal range
            if (Integer.valueOf(startRow) > numObs){
                endRow = String.valueOf(numObs);
                startRow = String.valueOf(numObs - defaultOffSet + 1);
            }
            if (Integer.valueOf(endRow) > numObs) {
                endRow = String.valueOf(numObs);
            }

            StringBuffer buffer = new StringBuffer();
            for (int i = Integer.valueOf(startRow); i <= Integer.valueOf(endRow); i++) {
                if (i > Integer.valueOf(startRow))
                    buffer.append("\n");
                String[] urlRankAndWordLocs = client.getRow(outputTable, String.valueOf(i)).get("value").split(",");
                String hashedURL = urlRankAndWordLocs[0];
                String finalScore = urlRankAndWordLocs[1];
                String[] wordLocs = urlRankAndWordLocs[2].split(" ");
                buffer.append(hashedURL + "\n");
                buffer.append(new String(client.get("pt-docID", hashedURL, "acc")) + "\n");
                buffer.append(finalScore + "\n");
                String value = client.getRow("pt-cleanCrawl", hashedURL).get("value");
                int commaIdx = value.indexOf(",");
                String[] words = value.substring(commaIdx + 1).split(" ");


                int numSnapShots = MAX_FREQ;
                if (numSnapShots > wordLocs.length) {
                    numSnapShots = wordLocs.length;
                }

                boolean isFirstResult = true;
                for (int j = 0; j < numSnapShots; j++) {
                    if (!isFirstResult) {
                        buffer.append("...");
                        isFirstResult = false;
                    }
                    boolean isFirstWord = true;
                    int loc = Integer.valueOf(wordLocs[j]);
                    for (int k = WINDOW_SIZE; k > 0; k--) {
                        if (loc - k >=0 ) {
                            if (isFirstWord) {
                                 buffer.append(words[loc - k]);
                                 isFirstWord = false;
                            } else {
                                buffer.append(" " + words[loc - k]);
                            }
                        }
                    }

                    for (int k = 0; k < WINDOW_SIZE; k++) {
                        if (loc + k < words.length) {
                            if (isFirstWord) {
                                buffer.append(words[loc + k]);
                                isFirstWord = false;
                            } else {
                                buffer.append(" " + words[loc + k]);
                            }
                        }
                    }
                }

                if (buffer.length() > 5000) {
                    res.write(buffer.toString().getBytes());
                }
            }

            if (!buffer.isEmpty())
                res.write(buffer.toString().getBytes());

            return "OK";
        });

        Server.get("/", (req, res)->{
           InputStream stream = new FileInputStream(new File("staticFiles/mainPage.html"));
           byte[] page = stream.readAllBytes();
           res.write(page);
           return "OK";
        });
    }

}
