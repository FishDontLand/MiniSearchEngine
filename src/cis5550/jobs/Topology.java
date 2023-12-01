package cis5550.jobs;

import cis5550.flame.*;
import cis5550.generic.Coordinator;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.HTTP;
import cis5550.tools.Hasher;
import cis5550.tools.Logger;
import cis5550.tools.URLParser;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Topology {
    private static Logger logger = Logger.getLogger(Worker.class);
    public static int MAX_NUM_LINK = 100;

    public static String normalizeLink(String link, String baseURL) {
        String[] normLinkComponents = URLParser.parseURL(link);
        String[] baseComponents = URLParser.parseURL(baseURL);

        // cut off string after #
        if (link.contains("#")) {
            int starIdx = link.indexOf("#");
            if (starIdx == 0) {
                link = "";
            } else {
                link = link.substring(0, starIdx);
            }
        }

        // if it is a path on the current site
        if (normLinkComponents[0] == null) {
            String path = baseComponents[3];
            String[] directories = path.split("/");

            // if it is a relative link
            if (!link.startsWith("/")) {
                int parentDirLevel = directories.length - 2;
                int relativeDirLevel = 0;
                String[] relativeDirectories = link.split("/");
                for (String dir : relativeDirectories) {
                    if (dir.equals("..")) {
                        relativeDirLevel++;
                        parentDirLevel--;
                    } else {
                        break;
                    }
                }
                StringBuffer buffer = new StringBuffer();
                if (parentDirLevel  >= 0) {
                    for (int i = 0; i <= parentDirLevel; i++) {
                        buffer.append("/" + directories[i]);
                    }
                }
                if (relativeDirLevel < relativeDirectories.length) {
                    for (int i = relativeDirLevel; i < relativeDirectories.length; i++) {
                        buffer.append("/" + relativeDirectories[i]);
                    }
                }
                if (buffer.isEmpty()) {
                    buffer.append("/");
                }
                normLinkComponents[3] = buffer.toString();
            } else {
                normLinkComponents[3] = link;
            }
        }

        if (normLinkComponents[0] == null) {
            normLinkComponents[0] = baseComponents[0] == null ? "https" : baseComponents[0];
        }

        // if domain name is missing, use the domain from base URL
        if (normLinkComponents[1] == null) {
            normLinkComponents[1] = baseComponents[1];
        }

        // add port if missing
        if (normLinkComponents[2] == null) {
            normLinkComponents[2] = normLinkComponents[0].equals("http") ? "80" : "443";
        }

        if (normLinkComponents[3] == null) {
            normLinkComponents[3] = "/";
        }

        if (!normLinkComponents[0].equals("http") && !normLinkComponents[0].equals("https"))
            return null;

        if (normLinkComponents[3].endsWith(".jpg") || normLinkComponents[3].endsWith(".jpeg")
            || normLinkComponents[3].endsWith(".gif") || normLinkComponents[3].endsWith(".png")
            || normLinkComponents[3].endsWith(".txt"))
            return null;

        return normLinkComponents[0] + "://" + normLinkComponents[1] + ":" + normLinkComponents[2] + normLinkComponents[3];
    }

    public static void run(FlameContext ctx, String[] args) throws Exception {

        // first get docID
        FlameRDD urlRDD = ctx.fromTableBatch("pt-crawl", r -> {
            if (r.get("url") != null && r.get("page") != null) {
                return r.get("url");
            }
            else
                return null;
        });

        FlamePairRDD docIDTable = urlRDD.mapToPairBatch(r-> {
            return new FlamePair(Hasher.hash(r), r);
        }).foldByKeyBatch("", (arg, s) -> {
            return arg.isEmpty() ? s : arg;
        });

        docIDTable.saveAsTable("docID");

        // upload the docID to flame workers
        Vector<String> allWorkers = Coordinator.getWorkers();
        String[] responses = new String[allWorkers.size()];
        Thread[] allThreads = new Thread[allWorkers.size()];
        for (int i = 0; i < allThreads.length; i++) {
            String workerAddr = allWorkers.elementAt(i);
            final int k = i;
            allThreads[i] = new Thread() {
                @Override
                public void run() {
                    try {
                        String coordinatorAddr = ctx.getKVS().getCoordinator();
                        String reqAddr = workerAddr + "/pairRdd/cache?input=" + docIDTable.getName()  + "&kvsCoordinator=" + coordinatorAddr;
                        HTTP.Response res = HTTP.doRequest("POST", reqAddr, null);
                        if (res.body() != null) {
                            responses[k] = new String(res.body());
                        }
                        if (res.statusCode() != 200) {
                            logger.error("response not 200, received " + res.statusCode());
                        }
                    } catch (Exception e) {
                        logger.error(e.toString());
                    }
                }
            };

            allThreads[i].start();
        }

        for (int i = 0; i < allThreads.length; i++) {
            allThreads[i].join();
        }


        FlameRDD adjacencyList = ctx.fromTableBatch("pt-crawl", r->{
            HashMap<String, String> cache = ctx.getCache();
            if ((r.get("url") != null) && (r.get("page") != null)) {
                String content = r.get("page");
                String source = r.get("url");

                Pattern pattern = Pattern.compile("<a .*?>", Pattern.DOTALL);
                Matcher matcher = pattern.matcher(content);

                String hashedSource = Hasher.hash(source);
                Set<String> allLinks = new HashSet<>();
                Set<String> visitLinks = new HashSet<>();
                visitLinks.add(hashedSource);
                int counter = 0;
                Pattern hrefPattern = Pattern.compile("href=\"(.+?)\"");
                while (matcher.find() && counter < MAX_NUM_LINK) {
                    String tag = matcher.group(0);
                    Matcher hrefMatcher = hrefPattern.matcher(tag);
                    if (hrefMatcher.find()) {
                        String link = hrefMatcher.group(1);
                        if (link.isEmpty())
                            continue;
                        String normLink = normalizeLink(link, source);
                        if (normLink == null)
                            continue;
                        String hashedLink = Hasher.hash(normLink);
                        if (!visitLinks.contains(hashedLink)) {
                            visitLinks.add(hashedLink);
                            try {
                                if (cache.containsKey(hashedLink)) {
                                    allLinks.add(hashedLink);
                                    counter++;
                                }
                            } catch (Exception e) {
                                logger.info("failed to retrieve link information for " + hashedLink);
                            }
                        }

                    }
                }
                return String.join(",", allLinks);
            }
            return null;
        });
        docIDTable.saveAsTable("pt-docID");
        adjacencyList.saveAsTable("pt-adjacency");

        FlamePairRDD pageTitles = ctx.fromTableToDiskBatch("pt-crawl", "pt-summary", false, r-> {
            HashMap<String, String> cache = ctx.getCache();
            if ((r.get("url") != null) && (r.get("page") != null)) {
                String content = r.get("page");

                Pattern titlePattern = Pattern.compile("<title>(.*?)</title>", Pattern.DOTALL);
                Matcher titleMatcher = titlePattern.matcher(content);

                if (titleMatcher.find()) {
                    try {
                        Row outputRow = new Row(r.key());
                        outputRow.put("value", titleMatcher.group(1));
                        List<Row> output = new LinkedList<>();
                        output.add(outputRow);
                        return output;
                    } catch (Exception e) {
                        logger.debug("failed to find the title of " + r.key());
                        return null;
                    }
                }
            }
            return null;
        });
    }
}
