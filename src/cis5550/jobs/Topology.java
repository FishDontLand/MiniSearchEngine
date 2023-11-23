package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlamePair;
import cis5550.flame.FlamePairRDD;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.tools.Hasher;
import cis5550.tools.Logger;
import cis5550.tools.URLParser;

import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Topology {
    private static Logger logger = Logger.getLogger(Topology.class);
    private static int MAX_NUM_LINK = 100;
    public static Set<String> getAllUrls(String source, String content) {
        Pattern pattern = Pattern.compile("<[aA] (.*?)>", Pattern.DOTALL);
        Matcher matcher = pattern.matcher(content);
        Set<String> allLinks = new HashSet<>();
        int counter = 0;
        double timeElapsed = -1;
        Pattern hrefPattern = Pattern.compile("href=\"(.+?)\"");
        while (matcher.find() && counter < MAX_NUM_LINK) {
            long start = System.currentTimeMillis();
            counter ++;
            String tag = matcher.group(1);
            Matcher hrefMatcher = hrefPattern.matcher(tag);
            if (hrefMatcher.find()) {
                String link = hrefMatcher.group(1);
                if (link.isEmpty())
                    continue;
                String normLink = normalizeLink(link, source);
                if (normLink == null)
                    continue;
                if (!normLink.equals(source))
                    allLinks.add(link);
            }
            long end = System.currentTimeMillis();
            timeElapsed = (double) (end - start) / 1000;
        }
        return allLinks;
    }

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
        FlameRDD rdd = ctx.fromTable("pt-crawl", r -> {
            KVSClient client = ctx.getKVS();
            if (r.get("url") != null & r.get("page") != null) {
                logger.debug("working on " + r.get("url"));
                logger.debug("hash code " + Hasher.hash(r.get("url")));
                if (Hasher.hash(r.get("url")).equals("qmlmoarovsvclgtqbgmmmqlixajouauefsdqasym")) {
                    System.out.println("triggered");
                }
                Set<String> allUrls = getAllUrls(r.get("url"), r.get("page"));
                List<String> urls = new LinkedList<>();
                for (String normLink : allUrls) {
                    urls.add(Hasher.hash(normLink));
                }
                return Hasher.hash(r.get("url")) + "," + String.join(",", urls);
            }
            else
                return null;
        });

        FlamePairRDD reverseLink = rdd.flatMapToPair(r -> {
            String[] urls = r.split(",");
            List<FlamePair> output = new LinkedList<>();
            for (int i = 1; i < urls.length; i++) {
                output.add(new FlamePair(urls[i], urls[0]));
            }
            return output;
        });

        FlamePairRDD nodes = rdd.flatMapToPair(r -> {
            List<FlamePair> output = new LinkedList<>();
            int firstComma = r.indexOf(",");
            String sourceURL = r.substring(0, firstComma);
            output.add(new FlamePair(sourceURL, ""));
            return output;
        });

        FlamePairRDD inClusterReverseLinks = nodes.join(reverseLink);

        FlamePairRDD inClusterLinks = inClusterReverseLinks.flatMapToPair(r -> {
            String destURL = r._1();
            // the first letter is comma
            String sourceURL = r._2().substring(1);
            List<FlamePair> output = new LinkedList<>();
            output.add(new FlamePair(sourceURL, destURL));
            return output;
        });


        FlamePairRDD adjacencyCogroup = nodes.cogroup(inClusterLinks);

        FlamePairRDD adjacencyList = adjacencyCogroup.flatMapToPair(r -> {
            String concatValue = r._2();
            int firstCommaIdx = concatValue.indexOf(",");
            List<FlamePair> output = new LinkedList<>();
            output.add(new FlamePair(r._1(), concatValue.substring(firstCommaIdx + 2, concatValue.length() - 1)));
           return output;
        });

        rdd.destroy();
        reverseLink.destroy();
        nodes.destroy();
        inClusterLinks.destroy();
        adjacencyCogroup.destroy();

        adjacencyList.saveAsTable("pt-adjacency");
    }
}
