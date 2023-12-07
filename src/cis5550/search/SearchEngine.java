package cis5550.search;

import cis5550.jobs.Indexer;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.webserver.Server;

import java.io.*;
import java.net.URLDecoder;
import cis5550.external.PorterStemmer;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class SearchEngine {
    private static int MAX_SEARCH_TERM = 10;
    private static int WINDOW_SIZE = 15;

    private static int MAX_SEARCH_RESUTTS = 200;
    private static KVSClient client;

    private static Set<String> blackList = new HashSet<>(Arrays.asList(Indexer.blackList));
     static public List<String> wordList = new ArrayList<String>();

    private static double corpusSize;
    private static int MAX_CHARS = 1000000;
    public static void main(String[] args) throws IOException {
        int portNum = Integer.valueOf(args[0]);
        client = new KVSClient(args[1]);
        corpusSize = Double.valueOf(new String(client.get("pt-summary", "pageNum", "value")));
        // Server.securePort(443);
        Server.port(80);
        // Server.staticFiles.location("staticFiles");

        long start = System.currentTimeMillis();
         Iterator<Row> itr = client.scanName("pt-invertindex");
         while (itr.hasNext()) {
             Row currentRow = itr.next();
             wordList.add(currentRow.key());
         }
         long end = System.currentTimeMillis();
         System.out.println("time elapsed: " + (end - start));
         System.out.println("total words: " + wordList.size());
         System.out.println("cache finished");
         Collections.sort(wordList);
        registerRoutes();
    }

    private static String getSearchResult(String query) throws Exception {
        String outputTableName = Hasher.hash(query);
        if (client.existsRow(outputTableName, "0"))
            return outputTableName;

        String queryWithoutPunc = query.replaceAll("[\\p{Punct}]", " ");
        String[] searchTerms = queryWithoutPunc.toLowerCase().split(" ");
        PorterStemmer stemmer = new PorterStemmer();

        Map<String, Double> l2Square = new HashMap<>();
        Map<String, Double> tfIdfBeforeNorm = new HashMap<>();
        Map<String, Integer> numSearchTerms = new HashMap<>();
        Map<String, Map<String, List<Integer>>> wordLocs = new HashMap<>();
        ConcurrentHashMap<String, Double> allPageRanks = new ConcurrentHashMap<>();

        // only search results based on the first 5 terms
        int counter = 0;
        List<Thread> threadList = new LinkedList<>();
        HashMap<String, String> validSearchTerms = new HashMap<>();
        int origSearchLen = 0;
        String spellCheckString = "";
        String originalSearchTerm;
        String stemmedSearchTerm;
        for (String s : searchTerms) {
            String origSearchTerm = s;
            if (s.isEmpty())
                continue;
            origSearchLen++;
            if (blackList.contains(s))
                continue;

            counter ++;
            if (counter == MAX_SEARCH_TERM)
                break;


            stemmer.add(s.toCharArray(), s.length());
            stemmer.stem();
            originalSearchTerm = s;
            stemmedSearchTerm = stemmer.toString();
            int index = Collections.binarySearch(wordList, stemmedSearchTerm);
            if (index < 0) {
                index = -(index + 1);
            }

            if (index > wordList.size() - 1) {
                index = wordList.size() - 1;
            }

            s = wordList.get(index);

            if (!stemmedSearchTerm.equals(s)) {
                if (spellCheckString.length() != 0) {
                    spellCheckString += ",";
                }
                spellCheckString += originalSearchTerm + "," + s;
            }

            System.out.println("valid search term " + s);

            final String searchTerm = s;
            validSearchTerms.put(origSearchTerm, searchTerm);


            Thread newThread = new Thread("search for word " + s) {
                public void run() {
                    // TODO: getting all the rows can be parallelized
                    byte[] content;
                    int maxNumDigit = 20;

                    try {
                        content = client.getTrunc("pt-invertindex", searchTerm, MAX_CHARS, maxNumDigit);
                    } catch (Exception e) {
                        System.out.println("failed to extract the word " + searchTerm);
                        return;
                    }

                    if (content == null) {
                        return;
                    }

                    String allInfo = new String(content);
                    String documentFreqStr = null;
                    String contentStr = new String(content);
                    int startOfCol = contentStr.indexOf(" ") + 1;
                    if (content.length < MAX_CHARS) {
                        int idx = allInfo.lastIndexOf("value");
                        allInfo = allInfo.substring(startOfCol, idx);
                        documentFreqStr = contentStr.substring(idx);
                    } else {
                        allInfo = allInfo.substring(startOfCol, allInfo.length() - maxNumDigit);
                        documentFreqStr = contentStr.substring(contentStr.length() - maxNumDigit);
                    }
                    int stopLoc = -1;
                    for (stopLoc = documentFreqStr.length() - 2; stopLoc >=0; stopLoc--) {
                        char c = documentFreqStr.charAt(stopLoc);
                        if ( (c - '0' < 0 || c - '9' > 0) && c != '.') {
                            break;
                        }
                    }
                    documentFreqStr = documentFreqStr.substring(stopLoc);

                    double documentFreq = Double.valueOf(documentFreqStr);

                    int offSet = 0;
                    while (true) {
                        int separatorIdx = allInfo.indexOf(" ", offSet);
                        if (separatorIdx < 0)
                            break;

                        int secondSeparatorIdx = allInfo.indexOf(" ", separatorIdx + 1);
                        if (secondSeparatorIdx < 0)
                            break;
                        int valueLen = Integer.valueOf(allInfo.substring(separatorIdx + 1, secondSeparatorIdx));
                        if (valueLen + secondSeparatorIdx > allInfo.length() - 1)
                            break;

                        String[] attributes = allInfo.substring(secondSeparatorIdx + 1, secondSeparatorIdx + valueLen + 1).split(":");
                        String linkId = allInfo.substring(offSet, separatorIdx);
                        Double pageRank = Double.valueOf(attributes[0]);
                        double termFreq = Double.valueOf(attributes[1]);
                        String[] locs = attributes[2].split(" ");

                        Double idf = Math.log(corpusSize / documentFreq);

                        allPageRanks.putIfAbsent(linkId, pageRank);
                        synchronized (tfIdfBeforeNorm) {

                            if (!tfIdfBeforeNorm.containsKey(linkId)) {
                                tfIdfBeforeNorm.put(linkId, termFreq * idf);
                            } else {
                                // update tfidf
                                Double currentTfIdf = tfIdfBeforeNorm.get(linkId);
                                currentTfIdf += termFreq * idf;
                                tfIdfBeforeNorm.put(linkId, currentTfIdf);
                            }
                        }

                        synchronized (l2Square) {
                            if (!l2Square.containsKey(linkId)) {
                                l2Square.put(linkId, termFreq * termFreq);
                            } else {
                                // update l2square
                                Double currentL2Square = l2Square.get(linkId);
                                currentL2Square += termFreq * termFreq;
                                l2Square.put(linkId, currentL2Square);
                            }
                        }

                        synchronized (numSearchTerms) {
                            if (!numSearchTerms.containsKey(linkId)) {
                                numSearchTerms.put(linkId, 1);
                            } else {
                                numSearchTerms.put(linkId, numSearchTerms.get(linkId) + 1);
                            }
                        }

                        synchronized (wordLocs) {
                            if (!wordLocs.containsKey(linkId)) {
                                wordLocs.put(linkId, new HashMap<>());
                            }
                            if (!wordLocs.get(linkId).containsKey(searchTerm)) {
                                wordLocs.get(linkId).put(searchTerm, new LinkedList<>());
                            }
                            List<Integer> termLocs = wordLocs.get(linkId).get(searchTerm);
                            for (String l : locs)
                                termLocs.add(Integer.valueOf(l));
                         }
                         offSet = secondSeparatorIdx + valueLen + 2;
                         if (offSet > allInfo.length())
                             break;
                    }
                }
            };

            threadList.add(newThread);
            newThread.start();
        }
        // wait for all the threads to finish
        for (Thread t : threadList) {
            t.join();
        }

        Map<String, Integer> locToDisplay = new HashMap<>();

        Map<String, Double> finalScore = new HashMap<>();
        Map<String, String> scoreDeompose = new HashMap<>();
        Map<String, Map<String, Set<Integer>>> relDisTMap = new HashMap<>();


        for (int i = 0; i < searchTerms.length; i++) {
            String term1 = searchTerms[i];
            if (!validSearchTerms.containsKey(term1))
                continue;
            for (int j = 0; j < searchTerms.length; j++) {
                String term2 = searchTerms[j];
                if (!validSearchTerms.containsKey(term2))
                    continue;
                if (!relDisTMap.containsKey(validSearchTerms.get(term1)))
                    relDisTMap.put(validSearchTerms.get(term1), new HashMap<>());
                Map<String, Set<Integer>> distToTerm = relDisTMap.get(validSearchTerms.get(term1));
                if (!distToTerm.containsKey(validSearchTerms.get(term2)))
                    distToTerm.put(validSearchTerms.get(term2), new HashSet<>());
                Set<Integer> dists = distToTerm.get(validSearchTerms.get(term2));
                dists.add(j - i);
            }
        }


        for (String linkId : tfIdfBeforeNorm.keySet()) {
            Map<String, List<Integer>> wordLocMap = wordLocs.get(linkId);
            Map<Integer, String> invWordLocMap = new HashMap<>();

            for (Map.Entry<String, List<Integer>> e : wordLocMap.entrySet()) {
                for (Integer loc : e.getValue()) {
                    invWordLocMap.put(loc, e.getKey());
                }
            }

            Integer bestLoc = null;
            TreeMap<Integer, String> termLocs = null;
            int scanWindowLen = origSearchLen;
            double bestScore = 0.0;
            int bestHits = 0;

            for (Integer loc : invWordLocMap.keySet()) {
                TreeMap<Integer, String> locsInPage = new TreeMap();
                double score = 1.0;
                String fixedTerm = invWordLocMap.get(loc);
                locsInPage.put(loc, fixedTerm);

                for (int i = -scanWindowLen + 1; i <= scanWindowLen - 1; i++) {
                    if (invWordLocMap.containsKey(loc + i)) {
                        if (i != 0) {
                            String term = invWordLocMap.get(loc + i);
                            Set<Integer> relDists = relDisTMap.get(invWordLocMap.get(loc)).get(term);
                            double posScore = 0.0;
                            for (int dist : relDists) {
                                if (i * dist <= 1E-8)
                                    continue;

                                // get more bonus if exact positions are similar
                                double distDiff = Math.abs(i - dist);
                                double gaussianDiff = Math.exp(-distDiff * distDiff / 2);
                                if (gaussianDiff + 1 > posScore) {
                                    posScore = gaussianDiff + 1;
                                    locsInPage.put(loc + i, term);
                                }
                            }
                            score += posScore;
                        }
                    }
                }

                if (score > bestScore) {
                    bestLoc = loc;
                    bestScore = score;
                    termLocs = locsInPage;
                    bestHits = 1;
                } else if (score > bestScore - 0.1) {
                    bestHits += 1;
                }
            }

            double bonus = (double) bestHits / validSearchTerms.size();
            if (bonus > 10) {
                bonus = 10;
            }


            double maxPageRankContribution = Math.log(allPageRanks.get(linkId));
            if (maxPageRankContribution > 3)
                maxPageRankContribution = 3;
            double searchTermContribution = (15 + bonus) * Math.log(1 + (double) bestScore / validSearchTerms.size());
            double tfIdfContribution = Math.log(tfIdfBeforeNorm.get(linkId)) - 0.5 * Math.log(l2Square.get(linkId));
            double searchFreqContribution = 0.5 * Math.log(numSearchTerms.get(linkId));

            double score = searchTermContribution + tfIdfContribution + tfIdfContribution
                            + maxPageRankContribution + searchFreqContribution;

            finalScore.put(linkId, score);
            locToDisplay.put(linkId, bestLoc);
            String scoreDetailStr = "total:" + score + " " + " PageRankContribution:" + maxPageRankContribution
                    + " searchTermContribution:" + searchTermContribution + " tfIdfContribution:" + tfIdfContribution
                    + " searchFreqContribution" + searchFreqContribution + " scanWindow:" + scanWindowLen
                    + " bestHits:" + bestHits
                    + " bestScore:" + bestScore + " bestMatch:" + termLocs.toString().replace(",", " ");
            scoreDeompose.put(linkId, scoreDetailStr);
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
        String tableSize = allDocs.length < MAX_SEARCH_RESUTTS ? String.valueOf(allDocs.length) : String.valueOf(MAX_SEARCH_RESUTTS);
        client.put(outputTableName, "0", "value", tableSize);
        for (String doc : allDocs) {
            if (rank == MAX_SEARCH_RESUTTS)
                break;
            client.put(outputTableName, String.valueOf(rank), "value", doc + "," + scoreDeompose.get(doc) + "," + locToDisplay.get(doc));
            rank ++;
        }
        client.put(outputTableName, "-1", "value", spellCheckString);
        return outputTableName;
    }

    public static void registerRoutes() {
        Server.get("/search", (req, res) -> {
            String encodedQuery = req.queryParams("query");
            // set up the value of starting row and end row
            int defaultOffSet = 10;
            String startRowStr = req.queryParams("start");
            int startRow = startRowStr == null ? 1 : Integer.parseInt(startRowStr);

            String endRowStr = req.queryParams("end");
            int endRow = endRowStr == null ? defaultOffSet - 1 + startRow : Integer.parseInt(endRowStr);

            String query = URLDecoder.decode(encodedQuery);
            Map<String, Double> score = new HashMap<>();
            String outputTable = getSearchResult(query);

            // read in the number of search results
            Row r;
            r = client.getRow(outputTable, "0");
            int numObs = Integer.valueOf(r.get("value"));

            // adjust the value of start row and end row if they fall outside the normal range
            if (startRow > numObs){
                endRow = numObs;
                startRow = numObs - defaultOffSet + 1;
            }
            if (endRow > numObs) {
                endRow = numObs;
            }

            StringBuffer buffer = new StringBuffer();
            buffer.append(client.getRow(outputTable, "-1").get("value"));
            for (int i = startRow; i <= endRow; i++) {
                if (buffer.length() != 0)
                    buffer.append("\n");
                Row entry = client.getRow(outputTable, String.valueOf(i));
                String[] urlRankAndWordLocs = entry.get("value").split(",");
                String hashedURL = urlRankAndWordLocs[0];
                String finalScore = urlRankAndWordLocs[1];
                int wordLoc = Integer.valueOf(urlRankAndWordLocs[2]);
                buffer.append(hashedURL + "\n");
                buffer.append(new String(client.get("pt-docID", hashedURL, "value")) + "\n");
                buffer.append(finalScore + "\n");
                Row titleRow = client.getRow("pt-summary", hashedURL);
                if (titleRow == null) {
                    buffer.append("no title\n");
                } else {
                    buffer.append(titleRow.get("value").replaceAll("[^a-zA-Z0-9\\p{P}]", " ") + "\n");
                }

                String value = client.getRow("pt-cleanCrawl", hashedURL).get("value");
                String[] words = value.split(" ");

                boolean isFirstWord = true;
                for (int k = WINDOW_SIZE; k > 0; k--) {
                    if (wordLoc - k >= 0) {
                        if (isFirstWord) {
                            buffer.append(words[wordLoc - k].replaceAll("[^a-zA-Z0-9\\p{P}]", " "));

                             isFirstWord = false;
                        } else {
                            buffer.append(" " + words[wordLoc - k].replaceAll("[^a-zA-Z0-9\\p{P}]", " "));
                        }
                    }
                }

                for (int k = 0; k < WINDOW_SIZE; k++) {
                    if (wordLoc + k < words.length) {
                        if (isFirstWord) {
                            buffer.append(words[wordLoc + k]);
                            isFirstWord = false;
                        } else {
                            buffer.append(" " + words[wordLoc + k]);
                        }
                    }
                }
            }

            if (!buffer.isEmpty())
                res.write(buffer.toString().getBytes());

            return "OK";
        });

        Server.get("/", (req, res) -> {
            InputStream stream = new FileInputStream(new File("src/staticFiles/home.html"));
            byte[] page = stream.readAllBytes();
            res.type("text/html");
            res.header("Cache-Control", "public, max-age=86400");
            res.write(page);
            return "OK";
        });
        Server.get("/home.js", (req, res) -> {
            InputStream stream = new FileInputStream(new File("src/staticFiles/home.js"));
            byte[] page = stream.readAllBytes();
            res.type("text/javascript");
            res.header("Cache-Control", "public, max-age=86400");
            res.write(page);
            return "OK";
        });
        Server.get("/home.css", (req, res) -> {
            InputStream stream = new FileInputStream(new File("src/staticFiles/home.css"));
            byte[] page = stream.readAllBytes();
            res.type("text/css");
            res.header("Cache-Control", "public, max-age=86400");
            res.write(page);
            return "OK";
        });
        Server.get("/img/favicon.ico", (req, res) -> {
            InputStream stream = new FileInputStream(new File("src/staticFiles/img/favicon.ico"));
            byte[] page = stream.readAllBytes();
            res.write(page);
            res.header("Cache-Control", "public, max-age=86400");
            return "OK";
        });
        Server.get("/img/favicon.png", (req, res) -> {
            InputStream stream = new FileInputStream(new File("src/staticFiles/img/favicon.png"));
            byte[] page = stream.readAllBytes();
            res.header("Cache-Control", "public, max-age=86400");
            res.write(page);
            return "OK";
        });
    }
}
