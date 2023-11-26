package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlamePair;
import cis5550.flame.FlamePairRDD;
import cis5550.flame.FlameRDD;
import cis5550.generic.Coordinator;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.HTTP;
import cis5550.tools.Hasher;
import cis5550.tools.Logger;

import java.util.*;

public class DocID {
    private static Logger logger = Logger.getLogger(DocID.class);
    public static void run(FlameContext ctx, String[] args) throws Exception {
        FlameRDD urlRDD = ctx.fromTable("pt-crawl", r -> {
            if (r.get("url") != null & r.get("page") != null) {
                return r.get("url");
            }
            else
                return null;
        });

        FlamePairRDD docIDTable = urlRDD.mapToPair(r-> {
            return new FlamePair(Hasher.hash(r), r);
        }).foldByKey("", (arg, s) -> {
           return arg.isEmpty() ? s : arg;
        });


        docIDTable.saveAsTable("pt-docID");
    }
}
