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

        FlamePairRDD allURLs = ctx.readTableAsFlamePair("pt-adjacency", r -> {
            return r.get("value");
        });

        FlamePairRDD state = allURLs.mapBatch(s->{
            return "1.0,1.0," + s;
        });

        allURLs.destroy();

        // define variables to be used in iterations
        FlamePairRDD transferTable;
        FlamePairRDD newRank;
        FlamePairRDD newState;
        int iters = 1;

        FlameRDD allDocs = ctx.fromTable("pt-docID", r-> {
            return "1";
        });

        String totalNum = allDocs.fold("0", (agg, value)->{
            return String.valueOf(Integer.valueOf(agg) + Integer.valueOf(value));
        });

        ctx.getKVS().put("pt-summary", "pageNum", "value", totalNum);

        allDocs.destroy();

        while (true) {
            // first iteration
             transferTable = state.flatMapToPairBatch(pair->{
                 String hashedUrl = pair._1();
                 String ranksAndURLs = pair._2();
                 int valueSeparatorIdx = ranksAndURLs.indexOf(",");
                 double curRank = Double.valueOf(ranksAndURLs.substring(0, valueSeparatorIdx));
                 String prevRankAndURLs = ranksAndURLs.substring(valueSeparatorIdx + 1);
                 valueSeparatorIdx = prevRankAndURLs.indexOf(",");
                 String urls = prevRankAndURLs.substring(valueSeparatorIdx + 1);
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
            newRank = transferTable.foldByKeyBatch("0.0", (agg, value)->{
                return String.valueOf(Double.valueOf(agg) + Double.valueOf(value));
            });

            transferTable.destroy();

            // step 6: update
            state.append(newRank);
            newRank.destroy();

            newState = ctx.readTableAsFlamePair(state.getName(), r->{
                return r.key() + "," + r.get("value") + "," + r.get("other-aggregatedValue");
            });

            state.destroy();

            state = newState.mapBatch(s->{
                int keyValueSep = s.indexOf(",");


                String url = s.substring(0, keyValueSep);
                String values = s.substring(keyValueSep + 1);

                int firstCommaIdx = values.indexOf(",");
                int lastCommaIdx = values.lastIndexOf(",");
                int secondCommaIdx = values.indexOf(",", firstCommaIdx + 1);

                String prevRank = values.substring(0, firstCommaIdx);
                String newPageRank = values.substring(lastCommaIdx + 1);
                String links = values.substring(secondCommaIdx + 1, lastCommaIdx);
                newPageRank = String.valueOf(Double.valueOf(newPageRank) + 0.15);
                return newPageRank + "," + prevRank + ","  + links;
            });

            newState.destroy();


            FlameRDD converged = state.flatMapBatch(pair -> {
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

        state.destroy();

    }
}
