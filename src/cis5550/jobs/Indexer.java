package cis5550.jobs;

import cis5550.external.PorterStemmer;
import cis5550.flame.*;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;

import java.util.*;

public class Indexer {
    public static void run(FlameContext ctx, String[] args) throws Exception  {
        // step1
        FlameRDD rdd = ctx.fromTable("pt-crawl", r -> {
            if (r.get("url") != null & r.get("page") != null)
                return r.get("url") + "," + r.get("page");
            else
                return null;
        });
        FlamePairRDD urlPageRdd = rdd.mapToPair(r -> {
            int firstCommaIdx = r.indexOf(",");
            return new FlamePair(r.substring(0, firstCommaIdx), r.substring(firstCommaIdx + 1));
        });

        // step2
        FlamePairRDD wordURLRdd = urlPageRdd.flatMapToPair(pair -> {
            String url = pair._1();
            String page = pair._2();

            // remove punctuations & CR LF;
            String[] strToRemove = new String[]{".", ",", ":", ";", "!", "?", "\"", "(", ")", "-", "\r", "\n", "\t", "\'"};
            for (String s : strToRemove) {
                page = page.replace(s, " ");
            }
            // remove http tags
            page = page.replaceAll("<.*?>", " ");
            // convert to lowercase
            page = page.toLowerCase();
            // split words
            String[] allWords = page.split(" ");
            PorterStemmer stemmer = new PorterStemmer();
            Map<String, List<String>> wordMap = new HashMap<>();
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

                if (!wordMap.containsKey(word))
                    wordMap.put(word, new LinkedList<>());
                wordMap.get(word).add(String.valueOf(counter + 1));

                if (!wordMap.containsKey(stemmedStr)){
                    wordMap.put(stemmedStr, new LinkedList<>());
                    wordMap.get(stemmedStr).add(String.valueOf(counter + 1));
                } else if (!stemmedStr.equals(word))
                    wordMap.get(stemmedStr).add(String.valueOf(counter + 1));




                counter++;
            }
            // To be continued
            List<FlamePair> output = new LinkedList<>();
            for (String w : wordMap.keySet()){
                String value = url + ":" + String.join(" ", wordMap.get(w));
                output.add(new FlamePair(w, value));
            }
            return output;
        });

        wordURLRdd = wordURLRdd.foldByKey("", (agg, s)->{
            return agg + (agg.isEmpty() ? "" : ",") + s;
        });

        wordURLRdd.saveAsTable("pt-index");
    }
}
