package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlamePair;
import cis5550.flame.FlamePairRDD;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.tools.Hasher;
import cis5550.tools.URLParser;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class PageRank {
    public static List<String> getAllUrls(String content) {
        Pattern pattern = Pattern.compile("<([aA].*?)>(.*?)</a>", Pattern.DOTALL);
        Matcher matcher = pattern.matcher(content);
        List<String> allLinks = new LinkedList<>();
        while (matcher.find()) {
            String tag = matcher.group(1);
            String[] tagSplit = tag.split(" ");
            for (String attribute : tagSplit) {
                if (attribute.startsWith("href=") || attribute.startsWith("HREF=")) {
                    String link = attribute.substring("href=".length() + 1, attribute.length() - 1);
                    allLinks.add(link);
                    break;
                }
            }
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

        return normLinkComponents[0] + "://" + normLinkComponents[1] + ":" + normLinkComponents[2] + normLinkComponents[3];
    }

    public static void run(FlameContext ctx, String[] args) throws Exception{
        double threshold = Double.valueOf(args[0]);
        double percentage = 1.0;
        if (args.length == 2)
            percentage = Double.valueOf(args[1]);

        FlameRDD rdd = ctx.fromTable("pt-crawl", r -> {
            if (r.get("url") != null & r.get("page") != null) {
                List<String> allUrls = getAllUrls(r.get("page"));
                List<String> urls = new LinkedList<>();
                for (String s : allUrls) {
                    if (!s.isEmpty())
                        urls.add(normalizeLink(s, r.get("url")));
                }
                return r.get("url") + "," + String.join(",", urls);
            }
            else
                return null;
        });
        FlamePairRDD state = rdd.mapToPair(s->{
            int separatorIdx = s.indexOf(",");
            String url = s.substring(0, separatorIdx);
            String links = s.substring(separatorIdx + 1);
            return new FlamePair(url, "1.0,1.0," + links);
        });

        // define variables to be used in iterations
        FlamePairRDD transferTable;
        FlamePairRDD newState;
        FlamePairRDD prevAndCurStates;
        int iters = 1;
        String totalNum = state.flatMap(pair -> {
            List<String > output = new LinkedList<>();
            output.add("1");
            return output;
        }).fold("0", (agg, value)->{
            return String.valueOf(Integer.valueOf(agg) + Integer.valueOf(value));
        });

        while (true) {
            // first iteration
             transferTable = state.flatMapToPair(pair->{
                String url = pair._1();
                String ranksAndURLs = pair._2();
                int separatorIdx = ranksAndURLs.indexOf(",");
                double curRank = Double.valueOf(ranksAndURLs.substring(0, separatorIdx));
                String prevRankAndURLs = ranksAndURLs.substring(separatorIdx + 1);
                separatorIdx = prevRankAndURLs.indexOf(",");
                double prevRank = Double.valueOf(prevRankAndURLs.substring(0, separatorIdx));
                String urls = prevRankAndURLs.substring(separatorIdx + 1);
                String[] allURLs = urls.split(",");
                Set<String> urlSet = new HashSet<>(Arrays.asList(allURLs));
                List<FlamePair> contributions = new LinkedList<>();
                for (String l : urlSet) {
                    contributions.add(new FlamePair(l, String.valueOf(0.85 * curRank / urlSet.size())));
                }
                contributions.add(new FlamePair(url, "0.0"));

                for (FlamePair p : contributions) {
                    System.out.println(p.toString());
                }
                return contributions;
            });

            // step 5: aggregate
            newState = transferTable.foldByKey("0.0", (agg, value)->{
                return String.valueOf(Double.valueOf(agg) + Double.valueOf(value));
            });

            // step 6: update
            prevAndCurStates = state.join(newState);
            state = prevAndCurStates.flatMapToPair(pair->{
                String url = pair._1();
                String values = pair._2();
                int firstCommaIdx = values.indexOf(",");
                int lastCommaIdx = values.lastIndexOf(",");
                int secondCommaIdx = values.indexOf(",", firstCommaIdx + 1);
                String prevRank = values.substring(0, firstCommaIdx);
                String newRank = values.substring(lastCommaIdx + 1);
                String links = values.substring(secondCommaIdx + 1, lastCommaIdx);
                newRank = String.valueOf(Double.valueOf(newRank) + 0.15);
                List<FlamePair> output = new LinkedList<>();
                output.add(new FlamePair(url, newRank + "," + prevRank + ","  + links));
                return output;
            });

            String convergeRanks = state.flatMap(pair -> {
                String url = pair._1();
                String ranksAndURLs = pair._2();
                int firstCommaIdx = ranksAndURLs.indexOf(",");
                int secondCommaIdx = ranksAndURLs.indexOf(",", firstCommaIdx + 1);
                double currentRank = Double.valueOf(ranksAndURLs.substring(0, firstCommaIdx));
                double prevRank = Double.valueOf(ranksAndURLs.substring(firstCommaIdx + 1, secondCommaIdx));
                boolean converge = Math.abs(currentRank - prevRank) < threshold;
                List<String> output = new LinkedList<>();
                output.add(converge ? "1" : "0");
                return output;
            }).fold("0", (agg, value) -> {
                return String.valueOf(Integer.valueOf(agg) + Integer.valueOf(value));
            });

            System.out.println("current iteration: " + iters);
            iters ++;
            System.out.println("number of nodes that converge: " + convergeRanks);

            if (Double.valueOf(convergeRanks) / Double.valueOf(totalNum) >= percentage)
                break;
        }

        // step 8: save results
        state.flatMapToPair(pair->{
            KVSClient client = ctx.getKVS();
            String url = pair._1();
            String ranksAndURLs = pair._2();
            int firstCommaIdx = ranksAndURLs.indexOf(",");
            String rank = ranksAndURLs.substring(0, firstCommaIdx);
            client.put("pt-pageranks", Hasher.hash(url), "rank", rank);
            List<FlamePair> output = new LinkedList<>();
            return output;
        });
    }
}
