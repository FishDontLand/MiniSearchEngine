package cis5550.flame;

import java.util.*;
import java.io.*;

import static cis5550.flame.FlameContextImpl.getID;
import static cis5550.webserver.Server.*;

import cis5550.tools.*;
import cis5550.kvs.*;
import cis5550.webserver.Request;
import cis5550.webserver.Response;

class Worker extends cis5550.generic.Worker {
    public static Random random = new Random();
    public static int seqLen = 6;

    private static Logger logger = Logger.getLogger(Worker.class);


	public static void main(String args[]) {
        if (args.length != 2) {
            System.err.println("Syntax: Worker <port> <coordinatorIP:port>");
            System.exit(1);
        }

        int port = Integer.parseInt(args[0]);
        String server = args[1];

          startPingThread(server, ""+port, port);
        final File myJAR = new File("__worker"+port+"-current.jar");

        port(port);

        post("/useJAR", (request,response) -> {
          FileOutputStream fos = new FileOutputStream(myJAR);
          fos.write(request.bodyAsBytes());
          fos.close();
          return "OK";
        });

        post("/rdd/flatMap", (req, res) -> {
            String from = req.queryParams("from");
            String to = req.queryParams("to");
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            FlameRDD.StringToIterable lamb = (FlameRDD.StringToIterable) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            Iterator<Row> allRows = client.scan(req.queryParams("input"), from, to);
            while(allRows.hasNext()) {
                Row r = allRows.next();
                Iterable<String> allResults = lamb.op(r.get("value"));
                if (allResults != null) {
                    for (String result : allResults) {
                        String rowName = getID();
                        client.put(req.queryParams("output"), rowName, "value", result);
                    }
                }
            }
            return null;
        });

        post("/pairRdd/flatMap", (req, res) -> {
           KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
           FlamePairRDD.PairToStringIterable lamb = (FlamePairRDD.PairToStringIterable) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
           Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"), req.queryParams("to"));
           while(allRows.hasNext()) {
               Row r = allRows.next();
               Set<String> allCols = r.columns();
               for (String col : allCols) {
                   Iterable<String> allStr = lamb.op(new FlamePair(r.key(), r.get(col)));
                   if (allStr != null) {
                       for (String value : allStr) {
                           String rowName = getID();
                           client.put(req.queryParams("output"), rowName, "value", value);
                       }
                   }
               }
           }
           return null;
        });

        post("/rdd/flatMapToPair", (req, res)-> {
            FlameRDD.StringToPairIterable lamb = (FlameRDD.StringToPairIterable) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            while (allRows.hasNext()) {
                Row r = allRows.next();
                Iterable<FlamePair> allPairs = lamb.op(r.get("value"));
                if (allPairs != null) {
                    for (FlamePair pair : allPairs) {
                        // all pairs are generated from the same row, so we can't use row name as column name
                        String newId = getID();
                        client.put(req.queryParams("output"), KeyEncoder.encode(pair._1()), newId, pair._2());
                    }
                }

            }
            return null;
        });

        post("/pairRdd/flatMapToPair", (req, res) -> {
            FlamePairRDD.PairToPairIterable lamb = (FlamePairRDD.PairToPairIterable) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            while (allRows.hasNext()) {
                Row r = allRows.next();
                Set<String> allCols = r.columns();
                for(String col : allCols) {
                    Iterable<FlamePair> allPairs = lamb.op(new FlamePair(r.key(), r.get(col)));
                    if (allPairs != null) {
                        for (FlamePair pair : allPairs) {
                            // all pairs are generated from the same row, so we can't use row name as column name
                            String newId = getID();
                            client.put(req.queryParams("output"), KeyEncoder.encode(pair._1()), newId, pair._2());
                        }
                    }
                }
            }
            return null;
        });

        post("/rdd/mapToPair", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            FlameRDD.StringToPair lamb = (FlameRDD.StringToPair) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            while (allRows.hasNext()) {
                Row r = allRows.next();
                FlamePair pair = lamb.op(r.get("value"));
                client.put(req.queryParams("output"), KeyEncoder.encode(pair._1()), r.key(), pair._2());
            }
            return null;
        });

        post("/rdd/mapPartitions", (req, res) -> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            FlameRDD.IteratorToIterator lamb = (FlameRDD.IteratorToIterator) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            Iterator<String> rowValueIterator = new Iterator<String>() {
                @Override
                public boolean hasNext() {
                    return allRows.hasNext();
                }

                @Override
                public String next() {
                    return allRows.next().get("value");
                }
            };
            Iterator<String> newRows = lamb.op(rowValueIterator);
            while (newRows.hasNext()) {
                client.put(req.queryParams("output"), getID(), "value", newRows.next());
            }
            return null;
        });

        post("/pairRdd/foldByKey", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            FlamePairRDD.TwoStringsToString lamb = (FlamePairRDD.TwoStringsToString)
                    Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            while (allRows.hasNext()) {
                Row r = allRows.next();
                String accumulator = req.queryParams("zeroElement");
                Set<String> allCols = r.columns();
                for (String col : allCols) {
                    accumulator = lamb.op(accumulator, r.get(col));
                }
                logger.info(r.key() + " accumulates to " + accumulator);
                client.put(req.queryParams("output"), r.key(), "aggregatedValue", accumulator);
            }
            return null;
        });

        post("/rdd/fold", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            FlamePairRDD.TwoStringsToString lamb = (FlamePairRDD.TwoStringsToString)
                    Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            String accumulator = req.queryParams("zeroElement");
            while (allRows.hasNext()) {
                Row r = allRows.next();
                accumulator = lamb.op(accumulator, r.get("value"));
            }
            return accumulator;
        });

        post("/rdd/intersection", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows1 = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            Iterator<Row> allRows2 = client.scan(req.queryParams("otherInput"), req.queryParams("from"),
                    req.queryParams("to"));
            Map<String, Integer> counter = new HashMap<>();
            countRows(allRows1, counter);
            countRows(allRows2, counter);

            for (Map.Entry<String, Integer> e : counter.entrySet()) {
                if (e.getValue() > 1) {
                    String rowName = getID();
                    client.put(req.queryParams("output"), rowName, "value", e.getKey());
                }
            }
            return null;
        });

        post("/rdd/sample", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            double prob = Double.valueOf(req.queryParams("prob"));
            while (allRows.hasNext()) {
                Row r = allRows.next();
                double randomNum = random.nextDouble(1.0);
                if (randomNum <= prob) {
                    client.put(req.queryParams("output"), getID(), "value", r.get("value"));
                }
            }
            return null;
        });

        post("/rdd/filter", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            FlameRDD.StringToBoolean lamb = (FlameRDD.StringToBoolean) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            while(allRows.hasNext()) {
                Row r = allRows.next();
                if (lamb.op(r.get("value"))) {
                    client.put(req.queryParams("output"), r.key(), "value", r.get("value"));
                }
            }
            return null;
        });

        post("/rdd/groupBy", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            FlameRDD.StringToString lamb = (FlameRDD.StringToString) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);

            while (allRows.hasNext()) {
                Row r = allRows.next();
                String key = lamb.op(r.get("value"));
                client.put(req.queryParams("output"), KeyEncoder.encode(key), r.key(), r.get("value"));
            }
            return null;
        });

        post("/fromTable", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            FlameContext.RowToString lamb = (FlameContext.RowToString) Serializer.byteArrayToObject(req.bodyAsBytes(), myJAR);
            while (allRows.hasNext()) {
                String value = lamb.op(allRows.next());
                if (value != null) {
                    String rowName = getID();
                    client.put(req.queryParams("output"), rowName, "value", value);
                }
            }
            return null;
        });


        post("/rdd/distinct", (req, res)->{
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            while (allRows.hasNext()) {
                Row r = allRows.next();
                client.put(req.queryParams("output"), r.get("value"), "value", r.get("value"));
            }
            return null;
        });

        post("/pairRdd/cache", (req, res)->{
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows = client.scan(req.queryParams("input"));
            while (allRows.hasNext()) {
                Row r = allRows.next();
                Coordinator.cache.add(r.key());
            }
            return null;
        });

        post("/pairRdd/join", (req, res)->{
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows2;
            Iterator<Row> allRows1 = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            while (allRows1.hasNext()) {
                Row r1 = allRows1.next();
                allRows2 = client.scan(req.queryParams("other"), req.queryParams("from"),
                        req.queryParams("to"));
                while (allRows2.hasNext()) {
                    Row r2 = allRows2.next();
                    if (r1.key().equals(r2.key())) {
                        for (String col1 : r1.columns()) {
                            for (String col2 : r2.columns()) {
                                client.put(req.queryParams("output"), r1.key(), getID(), r1.get(col1) + "," + r2.get(col2));
                            }
                        }
                    }
                }
            }
            return null;
        });

        post("/pairRdd/cogroup", (req, res)-> {
            KVSClient client = new KVSClient(req.queryParams("kvsCoordinator"));
            Iterator<Row> allRows2 = client.scan(req.queryParams("other"), req.queryParams("from"),
                    req.queryParams("to"));
            Iterator<Row> allRows1 = client.scan(req.queryParams("input"), req.queryParams("from"),
                    req.queryParams("to"));
            Set<String> allKeys = new HashSet<>();
            while (allRows1.hasNext()) {
                allKeys.add(allRows1.next().key());
            }
            while (allRows2.hasNext()) {
                allKeys.add(allRows2.next().key());
            }

            for (String key : allKeys) {
                allRows1 = client.scan(req.queryParams("input"), req.queryParams("from"),
                        req.queryParams("to"));
                allRows2 =  client.scan(req.queryParams("other"), req.queryParams("from"),
                        req.queryParams("to"));

                String val1 = rowValueStr(key, allRows1);
                String val2 = rowValueStr(key, allRows2);
                client.put(req.queryParams("output"), key, key, val1 + "," + val2);
            }
            return null;
        });


	}

    private static void countRows(Iterator<Row> iterator, Map<String, Integer> counter) {
        while (iterator.hasNext()) {
            Row r = iterator.next();
            if (!counter.containsKey(r.key())) {
                counter.put(r.key(), 0);
            }
            counter.put(r.key(), counter.get(r.key()) + 1);
        }
    }

    private static String rowValueStr(String key, Iterator<Row> iter) {
        StringBuffer buffer = new StringBuffer();
        buffer.append("[");
        while (iter.hasNext()) {
            Row r = iter.next();
            if (r.key().equals(key)) {
                for (String c : r.columns()) {
                    if (buffer.length() == 1) {
                        buffer.append(r.get(c));
                    } else {
                        buffer.append(",");
                        buffer.append(r.get(c));
                    }
                }
                break;
            }
        }
        buffer.append("]");
        return buffer.toString();
    }
}
