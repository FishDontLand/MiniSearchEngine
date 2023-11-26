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
                        HTTP.Response res = HTTP.doRequest("POST",
                                workerAddr + "/pairRdd/cache?input=" + docIDTable.getName(), null);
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


        docIDTable.saveAsTable("pt-docID");
    }
}
