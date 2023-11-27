package cis5550.flame;

import cis5550.kvs.Row;
import cis5550.tools.Logger;
import cis5550.tools.Serializer;

import java.util.*;

import static cis5550.flame.FlameContextImpl.getID;

public class FlamePairRDDImpl implements FlamePairRDD{
    private String name;

    private boolean isDeleted = false;
    private static Logger logger = Logger.getLogger(FlamePairRDDImpl.class);
    public FlamePairRDDImpl(String s) {
        this.name = s;
    }

    public String getName() {
        return this.name;
    }

    @Override
    public List<FlamePair> collect() throws Exception {
        List<FlamePair> allPairs = new LinkedList<>();
        logger.info("scan the name: " + this.name);
        Iterator<Row> iter = Coordinator.kvs.scan(this.name);
        while (iter.hasNext()) {
            Row r = iter.next();
            logger.info("row: " + r.toString());
            Set<String> allCols = r.columns();
            for (String col : allCols) {
                allPairs.add(new FlamePair(r.key(), r.get(col)));
            }
        }
        return allPairs;
    }

    @Override
    public FlamePairRDD foldByKey(String zeroElement, TwoStringsToString lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        Map<String, String> additionalArgs = new HashMap<>();
        additionalArgs.put("zeroElement", zeroElement);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/foldByKey", name, outputName, serializedLamb, additionalArgs);
        logger.info("fold by key output name: " + outputName);
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public FlamePairRDD foldByKeyBatch(String zeroElement, TwoStringsToString lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        Map<String, String> additionalArgs = new HashMap<>();
        additionalArgs.put("zeroElement", zeroElement);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/foldByKeyBatch", name, outputName, serializedLamb, additionalArgs);
        logger.info("fold by key output name: " + outputName);
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public void saveAsTable(String tableNameArg) throws Exception {
        Coordinator.kvs.rename(name, tableNameArg);
        this.name = tableNameArg;
    }
    @Override
    public void saveToTableEnd(String tableNameArg) throws Exception {
        Coordinator.kvs.saveTo(name, tableNameArg);
        this.name = tableNameArg;
    }

    @Override
    public FlameRDD flatMap(PairToStringIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/flatMap", name, outputName, serializedLamb, new HashMap<>());
        return new FlameRDDImpl(outputName);
    }

    @Override
    public FlameRDD flatMapBatch(PairToStringIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/flatMapBatch", name, outputName, serializedLamb, new HashMap<>());
        return new FlameRDDImpl(outputName);
    }

    @Override
    public FlamePairRDD mapBatch(FlameRDD.StringToString lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/mapBatch", name, outputName, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public void destroy() throws Exception {
        if (this.isDeleted) {
            throw new Exception("This Pair RDD has already been deleted");
        }
        Coordinator.kvs.delete(this.name);
        this.isDeleted = true;
    }

    @Override
    public FlamePairRDD flatMapToPair(PairToPairIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/flatMapToPair", name, outputName, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public FlamePairRDD flatMapToPairBatch(PairToPairIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/flatMapToPairBatch", name, outputName, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public FlamePairRDD aggregateToPairBatch(PairToPairIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/aggregateToPairBatch", name, outputName, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public void append(FlamePairRDD other) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("other", other.getName());
        FlameContextImpl.invokeOperation("/pairRdd/append", name, null, null, config);
    }

    @Override
    public FlamePairRDD join(FlamePairRDD other) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("other", other.getName());
        String outputName = getID();
        FlameContextImpl.invokeOperation("/pairRdd/join", name, outputName, null, config);
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public FlamePairRDD cogroup(FlamePairRDD other) throws Exception {
        String outputName = getID();
        Map<String, String> config = new HashMap<>();
        config.put("other", other.getName());
        FlameContextImpl.invokeOperation("/pairRdd/cogroup", name, outputName, null, config);
        return new FlamePairRDDImpl(outputName);
    }
}
