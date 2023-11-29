package cis5550.jobs;

import cis5550.flame.*;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;


import java.text.DecimalFormat;
import java.util.*;


public class PageRank {
    private static final DecimalFormat df = new DecimalFormat("0.000");
    public static void run(FlameContext ctx, String[] args) throws Exception{
        double threshold = Double.valueOf(args[0]);
        double percentage = 1.0;
        if (args.length == 2)
            percentage = Double.valueOf(args[1]);

        FlamePairRDD state = ctx.readRowsAsFlamePair("pt-adjacency", r -> {
            Row outputRow = new Row(r.key());
            outputRow.put("links", r.get("value"));
            outputRow.put("currentRank", "1.0");
            outputRow.put("prevRank", "1.0");
            outputRow.put("newRank", "0.15");
            return outputRow;
        });
        String stateName = state.getName();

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
             ctx.readRowsAsFlamePair(state.getName(), r->{
                 String links = r.get("links");
                 double currentRank = Double.valueOf(r.get("currentRank"));
                 double prevRank = Double.valueOf(r.get("prevRank"));
                 List<Row> contributions = new LinkedList<>();
                 if (!links.isEmpty()) {
                     String[] urlArr = links.split(",");
                     for (String l : urlArr) {
                         Row outputRow = new Row(l);
                         double value = 0.85 * currentRank / urlArr.length;
                         outputRow.put("newRank", String.valueOf(value));
                         contributions.add(outputRow);
                     }
                 }
                 ctx.getKVS().put(stateName, contributions, true);
                 return null;
            });

             FlameRDD converged = ctx.fromTableBatch(state.getName(), r-> {
                 Row newState = new Row(r.key());
                 newState.put("prevRank", r.get("currentRank"));
                 newState.put("currentRank", r.get("newRank"));
                 newState.put("newRank", "0.15");
                 List<Row> output = new LinkedList<>();
                 output.add(newState);
                 ctx.getKVS().put(stateName, output, false);

                 double currentRank = Double.valueOf(r.get("newRank"));
                 double prevRank = Double.valueOf(r.get("currentRank"));
                 double absDiff = currentRank - prevRank;
                 if (absDiff < 0)
                     absDiff = -absDiff;

                 if (absDiff < threshold)
                     return "1";
                 else
                     return "0";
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
        ctx.readRowsAsFlamePair(state.getName(), r->{
            KVSClient client = ctx.getKVS();
            String url = r.key();
            String rank = r.get("currentRank");
            client.put("pt-pageranks", url, "rank", df.format(Double.valueOf(rank)));
            return null;
        });

        state.destroy();

    }
}
