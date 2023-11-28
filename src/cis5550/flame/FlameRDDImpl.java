package cis5550.flame;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Serializer;

import java.util.*;
import java.util.stream.Collectors;

import static cis5550.flame.FlameContextImpl.getID;

public class FlameRDDImpl implements FlameRDD{
    private String name;
    public FlameRDDImpl(String s) {
        this.name = s;
    }

    private boolean isDeleted = false;

    @Override
    public int count() throws Exception {
        return Coordinator.kvs.count(this.name);
    }

    @Override
    public void saveAsTable(String tableNameArg) throws Exception {
        Coordinator.kvs.rename(name, tableNameArg);
        this.name = tableNameArg;
    }

    @Override
    public FlameRDD distinct() throws Exception {
        String outputName = getID();
        FlameContextImpl.invokeOperation("/rdd/distinct", name, outputName, null, new HashMap<>());
        return new FlameRDDImpl(outputName);
    }

    @Override
    public void destroy() throws Exception {
        if (this.isDeleted) {
            throw new Exception("The RDD has already been destroyed");
        }
        Coordinator.kvs.delete(this.name);
        this.isDeleted = true;

    }

    @Override
    public Vector<String> take(int num) throws Exception {
        Iterator<Row> allRows = Coordinator.kvs.scan(this.name);
        Vector<String> firstNRows = new Vector<>();
        int counter = 0;
        while (allRows.hasNext() && counter < num) {
            firstNRows.add(allRows.next().get("value"));
            counter++;
        }
        return firstNRows;
    }

    @Override
    public String fold(String zeroElement, FlamePairRDD.TwoStringsToString lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        Map<String, String> config = new HashMap<>();
        config.put("zeroElement", zeroElement);
        List<String> allOutput = FlameContextImpl.invokeOperation("/rdd/fold", name, outputName, serializedLamb, config);
        for (String s : allOutput) {
            zeroElement = lambda.op(s, zeroElement);
        }
        return zeroElement;
    }

    @Override
    public List<String> collect() throws Exception {
        List<String> allValues = new LinkedList<>();
        Iterator<Row> iter = Coordinator.kvs.scan(this.name);
        while (iter.hasNext()) {
            allValues.add(iter.next().get("value"));
        }
        return allValues;
    }

    @Override
    public FlameRDD flatMap(StringToIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/rdd/flatMap", name, outputName, serializedLamb, new HashMap<>());
        return new FlameRDDImpl(outputName);
    }

    @Override
    public FlameRDD mapBatch(StringToString lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/rdd/map", name, outputName, serializedLamb, new HashMap<>());
        return new FlameRDDImpl(outputName);
    }

    @Override
    public FlamePairRDD flatMapToPair(StringToPairIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/rdd/flatMapToPair", name, outputName, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public FlamePairRDD aggregateToPairBatch(FlameContext.RowToIterable lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/rdd/aggregateToPairBatch", name, outputName, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(outputName);
    }

//    @Override
//    public FlamePairRDD flatMapToPairBatch(StringToPairIterable lambda) throws Exception {
//        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
//        String outputName = getID();
//        FlameContextImpl.invokeOperation("/rdd/flatMapToPairBatch", name, outputName, serializedLamb, new HashMap<>());
//        return new FlamePairRDDImpl(outputName);
//    }

    @Override
    public FlamePairRDDImpl mapToPair(StringToPair lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/rdd/mapToPair", name, outputName, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public FlamePairRDDImpl mapToPairBatch(StringToPair lambda) throws Exception {
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        String outputName = getID();
        FlameContextImpl.invokeOperation("/rdd/mapToPairBatch", name, outputName, serializedLamb, new HashMap<>());
        return new FlamePairRDDImpl(outputName);
    }

    @Override
    public FlameRDD intersection(FlameRDD r) throws Exception {
        String outputName = getID();
        FlamePairRDDImpl data1 = this.mapToPair(s->{return new FlamePair(s, "1");});
        FlamePairRDDImpl data2 = this.mapToPair(s->{return new FlamePair(s, "1");});
        Map<String, String> configs = new HashMap<>();
        configs.put("otherInput", data2.getName());
        FlameContextImpl.invokeOperation("/rdd/intersection", data1.getName(), outputName, null, configs);
        Coordinator.kvs.delete(data1.getName());
        Coordinator.kvs.delete(data2.getName());
        return new FlameRDDImpl(outputName);
    }


    @Override
    public FlameRDD sample(double f) throws Exception {
        String outputName = getID();
        Map<String, String> configs = new HashMap<>();
        configs.put("prob", String.valueOf(f));
        FlameContextImpl.invokeOperation("/rdd/sample", name, outputName,null, configs);
        return new FlameRDDImpl(outputName);
    }

    @Override
    public FlamePairRDD groupBy(StringToString lambda) throws Exception {
        String outputName = getID();
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        FlameContextImpl.invokeOperation("/rdd/groupBy", name, outputName, serializedLamb, new HashMap<>());
        FlamePairRDD data =  new FlamePairRDDImpl(outputName);
        FlamePairRDD groupbyData = data.foldByKey("", (x, y) -> {
            if (x.length() == 0) {
                return y;
            }

            if (y.length() == 0) {
                return x;
            }
            return x + "," + y;
        });
        Coordinator.kvs.delete(outputName);
        return groupbyData;
    }

    @Override
    public FlameRDD filter(StringToBoolean lambda) throws Exception {
        String outputName = getID();
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        FlameContextImpl.invokeOperation("/rdd/filter", name, outputName, serializedLamb, new HashMap<>());
        return new FlameRDDImpl(outputName);
    }

    @Override
    public FlameRDD mapPartitions(IteratorToIterator lambda) throws Exception {
        String outputName = getID();
        byte [] serializedLamb = Serializer.objectToByteArray(lambda);
        FlameContextImpl.invokeOperation("/rdd/mapPartitions", name, outputName, serializedLamb, new HashMap<>());
        return new FlameRDDImpl(outputName);
    }

    @Override
    public String getName() {
        return name;
    }
}
