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
            "s", "t", "the", "this", "that", "to", "v", "ve", "w", "with"};
    public static void run(FlameContext ctx, String[] args) throws Exception  {
        Pattern wordPattern = Pattern.compile("[0-9a-z]+");

        Set<String> blackListSet = new HashSet<String>(Arrays.asList(blackList));

        FlamePairRDD invertIdx = ctx.fromTableToDiskBatch("pt-cleanCrawl", "pt-invertindex", r-> {
            KVSClient client = ctx.getKVS();
            HashMap<String, String> cache = ctx.getCache();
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

                        if (!wordMap.containsKey(stemmedStr)) {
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
                List<Row> allRows = new LinkedList<>();
                for (String word : wordMap.keySet()) {
                    Integer wordCount = wordCounter.get(word);
                    StringBuffer buffer = wordMap.get(word);
                    Row outputRow = new Row(word);
                    String value = pageRank + ":" + wordCount + ":" + buffer.toString();
                    outputRow.put(urlId, value);
                    allRows.add(outputRow);
                }

                return allRows;
        });

        FlamePairRDD wordCount = invertIdx.sum(r-> {
            Row output = new Row(r.key());
            output.put("count", String.valueOf(r.columns().size()));
            return output;
        });

        invertIdx.append(wordCount);

//        countByWord.saveToTableEnd("pt-invertIndex");
    }
}
