package cis5550.jobs;

import cis5550.external.PorterStemmer;
import cis5550.flame.*;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;

import java.util.*;

public class Indexer {
    public static void run(FlameContext ctx, String[] args) throws Exception  {
        // get page and url
        FlameRDD rdd = ctx.fromTable("pt-crawl", r -> {
            if (r.get("url") != null & r.get("page") != null){
                return r.get("url") + "," + r.get("page");
            }
            else
                return null;
        });

        FlamePairRDD urlPageRdd = rdd.mapToPair(r -> {
            KVSClient client = ctx.getKVS();
            int firstCommaIdx = r.indexOf(",");
            String url = r.substring(0, firstCommaIdx);
            String docId = Hasher.hash(url);
            client.put("docID", docId, "value", url);
            return new FlamePair(docId, r.substring(firstCommaIdx + 1));
        });

        // step2
        FlamePairRDD wordURLRdd = urlPageRdd.flatMapToPair(pair -> {
            KVSClient client = ctx.getKVS();
            String urlId = pair._1();
            String page = pair._2();
            // remove http tags
            page = page.replaceAll("<.*?>", " ");

            // remove punctuations & CR LF;
            page = page.replaceAll("[\\p{Punct}\r\n]", " ");
            // convert to lowercase
            page = page.toLowerCase();
            // split words
            String[] allWords = page.split(" ");
            PorterStemmer stemmer = new PorterStemmer();
            Map<String, StringBuffer> wordMap = new HashMap<>();
            Set<String> wordsSeen = new HashSet<>();
            int counter = 0;
            for (String word : allWords) {
                if (word.isEmpty())
                    continue;

                // find the stemmed str
                stemmer.add(word.toCharArray(), word.length());
                stemmer.stem();
                char[] buffer = stemmer.getResultBuffer();
                int length = stemmer.getResultLength();
                char[] stemmedChar = new char[length];
                System.arraycopy(buffer, 0, stemmedChar, 0, length);
                String stemmedStr = new String(stemmedChar);

                if (!wordsSeen.contains(stemmedStr)) {
                    wordsSeen.add(stemmedStr);
                }

                if (!wordMap.containsKey(stemmedStr)){
                    wordMap.put(stemmedStr, new StringBuffer());
                    wordMap.get(stemmedStr).append(String.valueOf(counter + 1));
                } else {
                    wordMap.get(stemmedStr).append(" " + String.valueOf(counter + 1));
                }

                counter++;
            }

            // To be continued
            List<FlamePair> output = new LinkedList<>();
            for (Map.Entry<String, StringBuffer> entry : wordMap.entrySet()){
                String value = urlId + ":" + entry.getValue().toString();
                output.add(new FlamePair(entry.getKey(), value));
            }
            return output;
        });

        wordURLRdd = wordURLRdd.foldByKey("", (agg, s)->{
            return agg + (agg.isEmpty() ? "" : ",") + s;
        });

        wordURLRdd.saveAsTable("pt-index");
        KVSClient client = ctx.getKVS();
        client.rename("docID", "pt-docID");
    }
}
