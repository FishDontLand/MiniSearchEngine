package cis5550.flame;

import cis5550.kvs.KVSClient;
import cis5550.tools.HTTP;
import cis5550.tools.Logger;
import cis5550.tools.Partitioner;
import cis5550.tools.Serializer;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.*;

public class FlameContextImpl implements FlameContext, Serializable{

    private static Random random = new Random();
    private static String allchoices = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

    private static int idLen = 20;

    private static Logger logger = Logger.getLogger(FlameContextImpl.class);
    private String jarFileName;
    private StringBuffer buffer;

    public FlameContextImpl(String s) {
        this.jarFileName = s;
        this.buffer = new StringBuffer();
    }

    public static String getID() {
        char [] newIdChar = new char[idLen];
        for (int i = 0; i < idLen; i++) {
            newIdChar[i] = allchoices.charAt(random.nextInt(allchoices.length()));
        }
        return new String(newIdChar);
    }

//    public synchronized static String getID() {
//        return LocalDateTime.now().toString() + random.nextInt(10000);
//    }
    public static List<String> invokeOperation(String s, String input, String output, byte [] lambda, Map<String, String> configs) throws Exception {
        // s is the name of operation
        // input is the name of input table
        // lambda is the serialized operation on each element
        // configs: other configuration parameters
        Partitioner partitioner = new Partitioner();
        int numWorkers = Coordinator.kvs.numWorkers();
        for (int i = 0; i < numWorkers; i++) {
            String startId = Coordinator.kvs.getWorkerID(i);
            String endId = null;
            String addr = Coordinator.kvs.getWorkerAddress(i);
            if (i < numWorkers - 1) {
                endId = Coordinator.kvs.getWorkerID(i + 1);
            }
            partitioner.addKVSWorker(addr, startId, endId);
            if (i == numWorkers - 1) {
                partitioner.addKVSWorker(addr, null, Coordinator.kvs.getWorkerID(0));
            }
        }

        for (String flameWorker : Coordinator.getWorkers()) {
            partitioner.addFlameWorker(flameWorker);
        }

        Vector<Partitioner.Partition> allPartitions = partitioner.assignPartitions();
        Thread[] allThreads = new Thread[allPartitions.size()];
        List<String> responses = new LinkedList<>();
        for (int i = 0; i < allThreads.length; i++) {
            Partitioner.Partition partition = allPartitions.get(i);
            String flameWorker = partition.assignedFlameWorker;
            String coordinator = Coordinator.kvs.getCoordinator();
            String from = partition.fromKey;
            String to = partition.toKeyExclusive;
            StringBuffer buffer = new StringBuffer();
            buffer.append(flameWorker);
            buffer.append(s);
            buffer.append("?input=" + input);
            buffer.append("&output=" + output);
            buffer.append("&kvsCoordinator=" + coordinator);
            if (from != null) {
                buffer.append("&from=" + from);
            }
            if (to != null) {
                buffer.append("&to=" + to);
            }
            for (Map.Entry<String, String> e : configs.entrySet()) {
                buffer.append("&" + e.getKey() + "=" + e.getValue());
            }


            allThreads[i] = new Thread() {
                @Override
                public void run() {
                    try {
                        HTTP.Response res = HTTP.doRequest("POST", buffer.toString(), lambda);
                        synchronized(responses) {
                            if (res.body() != null) {
                                responses.add(new String(res.body()));
                            }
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


        return responses;
    }
    @Override
    public KVSClient getKVS() {
        return Coordinator.kvs;
    }

    @Override
    public HashMap<String, String> getCache() {
        return Coordinator.cache;
    }

    @Override
    public void output(String s) {
        this.buffer.append(s);
    }

    public String getAllOutputs() {
        return buffer.toString();
    }

    @Override
    public FlameRDD parallelize(List<String> list) throws Exception {
        String tableName = getID();

        for (int i = 0; i < list.size(); i++) {
            logger.info("writing " + list.get(i));
            String key = getID();
            Coordinator.kvs.put(tableName, key, "value",  list.get(i));
        }

        return new FlameRDDImpl(tableName);

    }

    @Override
    public FlameRDD fromTable(String tableName, RowToString lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String output = getID();
        FlameContextImpl.invokeOperation("/fromTable", tableName, output, serializedLamb, new HashMap<>());
        return new FlameRDDImpl(output);
    }

    @Override
    public FlameRDD fromTableBatch(String tableName, RowToString lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String output = getID();
        FlameContextImpl.invokeOperation("/fromTableBatch", tableName, output, serializedLamb, new HashMap<>());
        return new FlameRDDImpl(output);
    }
    @Override
    public FlamePairRDDImpl fromTableToDiskBatch(String tableName, String saveName, boolean sumResults, RowToRowIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        Map<String, String> params = new HashMap<>();
        params.put("sum", "true");
        FlameContextImpl.invokeOperation("/fromTableToDiskBatch", tableName, saveName, serializedLamb, params);
        return new FlamePairRDDImpl(saveName);
    }

    public FlamePairRDD aggregateToPairBatch(String tableName, FlameContext.RowToIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String output = getID();
        FlameContextImpl.invokeOperation("/aggregateToPairBatch", tableName, output, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(output);
    };

    @Override
    public FlamePairRDD readTableAsFlamePair(String tableName, RowToString lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String output = getID();
        FlameContextImpl.invokeOperation("/fromTableBatch", tableName, output, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(output);
    }

    @Override
    public FlamePairRDD readRowsAsFlamePair(String tableName, RowToRow lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String output = getID();
        FlameContextImpl.invokeOperation("/tableToRowBatch", tableName, output, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(output);
    }

    @Override
    public void setConcurrencyLevel(int keyRangesPerWorker) {

    }

}
