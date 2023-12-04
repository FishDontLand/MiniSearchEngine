package cis5550.jobs;

import cis5550.external.PorterStemmer;
import cis5550.flame.FlameContext;
import cis5550.flame.FlamePairRDD;
import cis5550.flame.FlamePairRDDImpl;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class DocFreq {

    public static void run(FlameContext ctx, String[] args) throws Exception {
        Pattern wordPattern = Pattern.compile("[0-9a-z]+");

        Set<String> blackListSet = new HashSet<String>(Arrays.asList(Indexer.blackList));

        FlamePairRDD docFreq = ctx.fromTableToTableBatch("pt-cleanCrawl", "docFreq", true, r -> {
            KVSClient client = ctx.getKVS();
            ConcurrentHashMap<String, String> cache = ctx.getCache();
            String urlId = r.key();
            System.out.println("working on " + urlId);
            String pageRank = cache.get(urlId);
            if (pageRank == null) {
                pageRank = new String(client.get("pt-pageranks", urlId, "rank"));
                cache.put(urlId, pageRank);
            }
            String cleanPage = r.get("value");
            String[] allWords = cleanPage.split(" ");
            PorterStemmer stemmer = new PorterStemmer();
            Map<String, Integer> wordCounter = new HashMap<>();
            for (int i = 0; i < allWords.length; i++) {
                String word = allWords[i];
                if (word.isEmpty())
                    continue;

                if (word.length() > 40)
                    continue;

                word = word.toLowerCase();

                if (blackListSet.contains(word))
                    continue;

                Matcher matcher = wordPattern.matcher(word);
                if (matcher.matches()) {
                    // find the stemmed str
                    stemmer.add(word.toCharArray(), word.length());
                    stemmer.stem();
                    String stemmedStr = new String(stemmer.toString());

                    if (!wordCounter.containsKey(stemmedStr)) {
                        wordCounter.put(stemmedStr, 1);
                    } else {
                        wordCounter.put(stemmedStr, wordCounter.get(stemmedStr) + 1);
                    }
                }

            }

            // To be continued
            List<Row> allRows = new LinkedList<>();
            for (String word : wordCounter.keySet()) {
                Integer wordCount = wordCounter.get(word);
                Row outputRow = new Row(word);
                outputRow.put("value", String.valueOf(wordCount));
                allRows.add(outputRow);
            }

            return allRows;
        });

        FlamePairRDD invertIdx = new FlamePairRDDImpl("pt-invertindex");
        invertIdx.append(docFreq);
        ctx.getKVS().flush(invertIdx.getName());
    }
};
