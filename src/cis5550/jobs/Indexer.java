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
    private static String[] blackList = new String[] {"a", "above", "after", "again", "against", "all",
            "am", "an", "and", "any", "are", "as", "at", "b", "be", "because", "been", "before", "being", "below",
            "between", "both", "but", "by", "c", "can", "cannot", "could", "did", "do", "does", "doing", "don", "down",
            "during", "e", "each", "few", "for", "from", "further", "had", "has", "have", "he", "her", "here", "him",
            "his", "how", "i", "if", "in", "into", "is", "it", "its", "itself", "let", "j", "me", "more", "most", "must",
            "my", "myself", "no", "nor", "of", "off", "on", "only", "or", "other", "ought", "our", "ours", "ourselves",
            "s", "the", "this", "that", "v", "ve", "w", "with"};
    public static void run(FlameContext ctx, String[] args) throws Exception  {
        // get page and url
        FlameRDD rdd = ctx.fromTable("pt-crawl", r -> {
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
                return Hasher.hash(url) + "," + cleanPage;
            }
            else
                return null;
        });

        FlamePairRDD urlPageRdd = rdd.mapToPair(r -> {
            int firstCommaIdx = r.indexOf(",");
            String docId = r.substring(0, firstCommaIdx);
            return new FlamePair(docId, r.substring(firstCommaIdx + 1));
        });

        rdd.saveAsTable("pt-cleanCrawl");

        Pattern wordPattern = Pattern.compile("[0-9a-z]+");

        Set<String> blackListSet = new HashSet<String>(Arrays.asList(blackList));

        // step2
        FlamePairRDD countByWord = urlPageRdd.aggregateToPairBatch(pair -> {
            KVSClient client = ctx.getKVS();
            HashMap<String, String> cache = ctx.getCache();
            String urlId = pair._1();
            String page = pair._2();
            System.out.println("working on " + urlId);
            String pageRank = cache.get(urlId);
            if (pageRank == null) {
                pageRank = new String(client.get("pt-pageranks", urlId, "rank"));
                cache.put(urlId, pageRank);
            }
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

                word = word.toLowerCase();

                if (blackListSet.contains(word))
                    continue;

                Matcher matcher = wordPattern.matcher(word);
                if (matcher.matches()) {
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
            List<Row> allRows = new LinkedList<>();
            for (String word : wordMap.keySet()){
                Integer wordCount = wordCounter.get(word);
                StringBuffer buffer = wordMap.get(word);
                Row r = new Row(word);
                String value = pageRank + ":" + wordCount + ":" + buffer.toString();
                r.put(urlId, value);
                allRows.add(r);
                output.add(new FlamePair(word, "1"));
            }

            client.put("pt-invertIndex", allRows, false);

            return output;
        });

        urlPageRdd.destroy();

        ctx.getKVS().flush("pt-invertIndex");


//        FlamePairRDD wordCount = wordURLRdd.foldByKeyBatch("0", (agg, s)-> {
//            return String.format("%07d", Integer.valueOf(agg) + 1);
//        });

        countByWord.saveToTableEnd("pt-invertIndex");
    }
}
