package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlamePair;
import cis5550.flame.FlamePairRDD;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;


import java.text.DecimalFormat;
import java.util.*;


public class PageRank {
    private static final DecimalFormat df = new DecimalFormat("0.000");
    public static void run(FlameContext ctx, String[] args) throws Exception{
        double threshold = Double.valueOf(args[0]);
        double percentage = 1.0;
        if (args.length == 2)
            percentage = Double.valueOf(args[1]);

        FlameRDD allURLs = ctx.fromTable("pt-adjacency", r -> {
            // each word only corresponds to one list of urls, so the name has -0 at the end;
            return r.key() + "," + r.get("value");
        });

        FlamePairRDD state = allURLs.mapToPair(s->{
            int separatorIdx = s.indexOf(",");
            String url = s.substring(0, separatorIdx);
            int secondSeparatorIdx = s.indexOf(",", separatorIdx + 1);
            String links = s.substring(secondSeparatorIdx + 1);
            return new FlamePair(url, "1.0,1.0," + links);
        });

        // define variables to be used in iterations
        FlamePairRDD transferTable;
        FlamePairRDD newState;
        FlamePairRDD prevAndCurStates;
        int iters = 1;
        FlameRDD counts = state.flatMap(pair -> {
            List<String > output = new LinkedList<>();
            output.add("1");
            return output;
        });

        String totalNum = counts.fold("0", (agg, value)->{
            return String.valueOf(Integer.valueOf(agg) + Integer.valueOf(value));
        });

        ctx.getKVS().put("pt-summary", "pageNum", "value", totalNum);

        while (true) {
            // first iteration
             transferTable = state.flatMapToPairBatch(pair->{
                 String hashedUrl = pair._1();
                 String ranksAndURLs = pair._2();
                 int separatorIdx = ranksAndURLs.indexOf(",");
                 double curRank = Double.valueOf(ranksAndURLs.substring(0, separatorIdx));
                 String prevRankAndURLs = ranksAndURLs.substring(separatorIdx + 1);
                 separatorIdx = prevRankAndURLs.indexOf(",");
//                     double prevRank = Double.valueOf(prevRankAndURLs.substring(0, separatorIdx));
                 String urls = prevRankAndURLs.substring(separatorIdx + 1);
                 List<FlamePair> contributions = new LinkedList<>();
                 if (!urls.isEmpty()) {
                     String[] urlArr = urls.split(",");
                     for (String l : urlArr) {
                         double value = 0.85 * curRank / urlArr.length;
                         contributions.add(new FlamePair(l, String.valueOf(value)));
                     }
                 }
                 contributions.add(new FlamePair(hashedUrl, "0.0"));
                 return contributions;
            });

            // step 5: aggregate
            newState = transferTable.foldByKey("0.0", (agg, value)->{
                return String.valueOf(Double.valueOf(agg) + Double.valueOf(value));
            });

            transferTable.destroy();

            // step 6: update
            prevAndCurStates = state.join(newState);

            state.destroy();
            newState.destroy();

            state = prevAndCurStates.flatMapToPairBatch(pair->{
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

            prevAndCurStates.destroy();


            FlameRDD converged = state.flatMap(pair -> {
                String ranksAndURLs = pair._2();
                int firstCommaIdx = ranksAndURLs.indexOf(",");
                int secondCommaIdx = ranksAndURLs.indexOf(",", firstCommaIdx + 1);
                double currentRank = Double.valueOf(ranksAndURLs.substring(0, firstCommaIdx));
                double prevRank = Double.valueOf(ranksAndURLs.substring(firstCommaIdx + 1, secondCommaIdx));
                boolean converge = Math.abs(currentRank - prevRank) < threshold;
                List<String> output = new LinkedList<>();
                output.add(converge ? "1" : "0");
                return output;
            });

            String convergeRanks = converged.fold("0", (agg, value) -> {
                return String.valueOf(Integer.valueOf(agg) + Integer.valueOf(value));
            });

            converged.destroy();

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
            client.put("pt-pageranks", url, "rank", df.format(Double.valueOf(rank)));
            List<FlamePair> output = new LinkedList<>();
            return output;
        });

    }
}
