package cis5550.jobs;

import cis5550.external.PorterStemmer;
import cis5550.flame.*;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Indexer {
    private static String[] blackList = new String[] {"the", "of", "and", "in", "on", "to", "a", "is", "as", "by",
    "s", "for"};
    public static void run(FlameContext ctx, String[] args) throws Exception  {
        // get page and url
        FlameRDD rdd = ctx.fromTable("pt-crawl", r -> {
            KVSClient client = ctx.getKVS();
            String url = r.get("url");
            String page = r.get("page");
            if (url != null && page != null){
                // remove useless sections
                Pattern patternToRemove = Pattern.compile("<style.*?>.*?</style>|<script.*?>.*?</script>", Pattern.DOTALL);
                String cleanPage = patternToRemove.matcher(page).replaceAll(" ");
                // remove tags
                cleanPage = Pattern.compile("<.*?>", Pattern.DOTALL).matcher(cleanPage).replaceAll(" ");
                // remove punctuations and CRLF
                cleanPage = Pattern.compile("[\r\n\t\\p{Punct}]").matcher(cleanPage).replaceAll(" ");
                // remove extra space
                cleanPage = Pattern.compile(" +").matcher(cleanPage).replaceAll(" ");
                try {
                    client.put("pt-testDocID", Hasher.hash(url), "value", url);
                } catch (Exception e) {
                    System.out.println("failed to write the docid for " + url);
                }

                return Hasher.hash(url) + "," + cleanPage;
            }
            else
                return null;
        });

        rdd.saveAsTable("pt-cleanCrawl");

        FlamePairRDD urlPageRdd = rdd.mapToPair(r -> {
            KVSClient client = ctx.getKVS();
            int firstCommaIdx = r.indexOf(",");
            String docId = r.substring(0, firstCommaIdx);
            return new FlamePair(docId, r.substring(firstCommaIdx + 1));
        });

        Pattern wordPattern = Pattern.compile("[0-9a-zA-Z]+");

        Set<String> blackListSet = new HashSet<String>(Arrays.asList(blackList));
        // step2
        FlamePairRDD wordURLRdd = urlPageRdd.flatMapToPair(pair -> {
            KVSClient client = ctx.getKVS();
            String urlId = pair._1();
            String page = pair._2();
            String pageRank = new Strding(client.get("pt-pageranks", urlId, "rank"));
            // remove http tags
            // split words
            String[] allWords = page.split(" ");
            PorterStemmer stemmer = new PorterStemmer();
            Map<String, StringBuffer> wordMap = new HashMap<>();
            Map<String, Integer> wordCounter = new HashMap<>();
            for (int i = 0; i < allWords.length; i++) {
                String word = allWords[i];
                if (word.length() > 40)
                    continue;
                if (blackListSet.contains(word))
                    continue;

                Matcher matcher = wordPattern.matcher(word);
                if (matcher.matches()) {
                    word = word.toLowerCase();

                    // find the stemmed str
                    stemmer.add(word.toCharArray(), word.length());
                    stemmer.stem();
                    String stemmedStr = new String(stemmer.toString());

                    if (!wordMap.containsKey(stemmedStr)){
                        wordMap.put(stemmedStr, new StringBuffer());
                        wordMap.get(stemmedStr).append(String.valueOf(i));
                        wordCounter.put(stemmedStr, 1);
                    } else {
                        wordMap.get(stemmedStr).append(" " + String.valueOf(i));
                        wordCounter.put(stemmedStr, wordCounter.get(stemmedStr) + 1);
                    }
                }


            }

            // To be continued
            List<FlamePair> output = new LinkedList<>();
            for (String word : wordMap.keySet()){
                Integer wordCount = wordCounter.get(word);
                StringBuffer buffer = wordMap.get(word);
                String value = "1:" + urlId + ":" + pageRank + ":" + wordCount + ":" + buffer.toString();
                output.add(new FlamePair(word, value));
            }
            return output;
        });

        wordURLRdd = wordURLRdd.foldByKey("", (agg, s)->{
            if (agg.isEmpty())
                return s;
            int colonIdx = agg.indexOf(":");
            int accCount = Integer.valueOf(agg.substring(0, colonIdx));
            String newAgg = (accCount + 1) + ":" + agg.substring(colonIdx + 1);
            return newAgg + "," + s.substring(2);
        });

        wordURLRdd.saveAsTable("pt-invertIndex");
    }
}
