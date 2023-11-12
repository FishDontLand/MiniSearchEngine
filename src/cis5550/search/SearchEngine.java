package cis5550.search;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.tools.KeyEncoder;
import cis5550.webserver.Server;

import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.*;

public class SearchEngine {
    private static KVSClient client;
    public static void main(String[] args) {
        int portNum = Integer.valueOf(args[0]);
        client = new KVSClient(args[1]);

        Server.port(portNum);
        registerRoutes();
    }

    private static String getSearchResult(String query) throws Exception{
        int corpusSize = 9;
        String outputTableName = Hasher.hash(query);
        if (client.existsRow(outputTableName, "0"))
            return outputTableName;

        String queryWithoutPunc = query.replaceAll("[\\p{Punct}]", " ");
        String[] searchTerms = queryWithoutPunc.split(" ");

        // summarize frequency of search terms in the query
        Map<String, Integer> freqMap = new HashMap<>();
        for (String s : searchTerms){
            if (!s.isEmpty()) {
                if (!freqMap.containsKey(s)) {
                    freqMap.put(s, 0);
                }
                freqMap.put(s, freqMap.get(s) + 1);
            }
        }

        // calculate idf
        Map<String, Double> queryTfIdfMap = new HashMap<>();
        Map<String, Map<String, Integer>> docFreqMap= new HashMap<>();
        for (String s : freqMap.keySet()) {
            if (!s.isEmpty()) {
                Row indexRow = client.getRow("pt-index", KeyEncoder.encode(s));
                String links = indexRow.get("acc");
                String[] linkArr = links.split(",");
                for (String l : linkArr) {
                    int lastCommaIdx = l.lastIndexOf(":");
                    String url = l.substring(0, lastCommaIdx);
                    if (!docFreqMap.containsKey(url)) {
                        docFreqMap.put(url, new HashMap<String, Integer>());
                    }
                    String[] wordLocs = l.substring(lastCommaIdx + 1).split(" ");
                    docFreqMap.get(url).put(s, wordLocs.length);
                }

                double idf = Math.log(corpusSize / (double) linkArr.length);
                queryTfIdfMap.put(s, idf * freqMap.get(s));
            }
        }

        // TODO: reuse the result table if it already exists!
        Map<String, Double> finalScore = new HashMap<>();
        for (Map.Entry<String, Map<String, Integer>> entry : docFreqMap.entrySet()) {
            int l2Norm = 0;
            double tfidf = 0.0;
            for (Map.Entry<String, Integer> termFreq : entry.getValue().entrySet()) {
                l2Norm += termFreq.getValue() * termFreq.getValue();
                tfidf += termFreq.getValue() * queryTfIdfMap.get(termFreq.getKey());
            }
            tfidf /= Math.sqrt(l2Norm);
            String rowName = entry.getKey();
            double pagerank = Double.valueOf(client.getRow("pt-pageranks", Hasher.hash(rowName)).get("rank"));
            finalScore.put(entry.getKey(), tfidf * pagerank);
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
            r.put("value", doc);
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
            int defaultLen = 500;
            int bufferLen = 5000;
            for (int i = Integer.valueOf(startRow); i <= Integer.valueOf(endRow); i++) {
                if (i > Integer.valueOf(startRow))
                    buffer.append("\n");
                String url = client.getRow(outputTable, String.valueOf(i)).get("value");
                buffer.append(url + "\n");
                String content = client.getRow("pt-crawl", Hasher.hash(url)).get("page").replace("\n", " ").replace("\r", " ");
                content = URLEncoder.encode(content);
                buffer.append(content);
                if (buffer.length() > 5000) {
                    res.write(buffer.toString().getBytes());
                }
            }

            if (!buffer.isEmpty())
                res.write(buffer.toString().getBytes());

            return "OK";
        });
    }

}
