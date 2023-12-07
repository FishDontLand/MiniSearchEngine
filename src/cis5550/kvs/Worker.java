
package cis5550.kvs;

import cis5550.tools.KeyEncoder;
import cis5550.tools.Logger;
import cis5550.webserver.Response;
import cis5550.webserver.Server;

import java.io.*;
import java.net.URLEncoder;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class Worker extends cis5550.generic.Worker {
    private static final Logger logger = Logger.getLogger(Worker.class);

    protected static Map<String, Map<String, Row>> data;

    protected static Map<String, Map<String, Row>> persistData;

    static String storageDir;

    static int threshold = 131072;

    Worker() {
    }

    static synchronized void createTableIfNecessary(String tableName, boolean isDynamic) throws FileNotFoundException {
        if (data.get(tableName) == null) {
            data.put(tableName, new HashMap());
            if (tableName.startsWith("pt-")) {
                (new File(storageDir + File.separator + KeyEncoder.encode(tableName))).mkdirs();
                if (isDynamic)
                    persistData.put(tableName, new HashMap<>());
            }
        }

    }
    
    static synchronized Row getRow(String tableName, String rowName, boolean throwErrorIfNotExist) throws Exception {
        if (tableName.startsWith("pt-")) {
            File file = new File(storageDir + File.separator + KeyEncoder.encode(tableName) + File.separator + KeyEncoder.encode(rowName));
            if (!file.exists()) {
                return null;
            } else {
                FileInputStream stream = new FileInputStream(file);
                Row r = Row.readFrom(stream);
                stream.close();
                return r;
            }
        } else {
            Map<String, Row> table = data.get(tableName);
            if (table == null) {
                throw new KVSException("Table '" + tableName + "' not found", 404);
            } else {
                Row row = table.get(rowName);
                if (row == null) {
                    if (throwErrorIfNotExist) {
                        throw new KVSException("Row '" + rowName + "' not found in table '" + tableName + "'", 404);
                    } else {
                        return null;
                    }
                } else {
                    return row;
                }
            }
        }
    }

    static synchronized void putRow(String tableName, Row r, boolean dynamicMemory, boolean addUp) throws Exception {
       if (dynamicMemory) {
           Map<String, Row> table;
           if (tableName.startsWith("pt-")) {
               table = persistData.get(tableName);
           } else {
               table = data.get(tableName);
           }

           if (r == null && table == null)
               return;

           if (r != null) {
               Row existRow = table.get(r.key());
               if (existRow == null) {
                   table.put(r.key(), r);
               } else {
                   Set<String> allCols = r.columns();
                   for (String col : allCols) {
                       if (addUp) {
                           double value = Double.valueOf(existRow.get(col));
                           value += Double.valueOf(r.get(col));
                           existRow.put(col, String.valueOf(value));
                       } else {
                           existRow.put(col, r.get(col));
                       }
                   }
               }
           }

            if (tableName.startsWith("pt-") && ((table.size() > threshold) || (r == null))) {
                logger.info("save to disk");
                String[] allKeys = table.keySet().toArray(new String[0]);
                int numThreads = 3;
                Thread[] threads = new Thread[numThreads];
                int threadRowNum = allKeys.length / numThreads;
                for (int i = 0; i < numThreads; i++) {
                    final int startIdx = i * threadRowNum;
                    final int endIdx;
                    if (i < numThreads - 1) {
                        endIdx = (i + 1) * threadRowNum - 1;
                    } else{
                        endIdx = allKeys.length - 1;
                    }

                    threads[i] = new Thread("Writer:" + i) {
                        @Override
                        public void run() {
                            for (int j = startIdx; j <= endIdx; j++) {
                                logger.debug("dumping: " + allKeys[j]);
                                Row row = table.get(allKeys[j]);
                                if (row == null) {
                                    continue;
                                }
                                File file = new File(storageDir + File.separator + KeyEncoder.encode(tableName) + File.separator + KeyEncoder.encode(row.key()));
                                boolean fileExists = file.exists();
                                try {
                                    FileOutputStream stream = new FileOutputStream(file, true);
                                    if (fileExists) {
                                        stream.write(row.getColumnBytes());
                                    } else {
                                        stream.write(row.toByteArray());
                                    }
                                    stream.close();
                                } catch (Exception e) {
                                    logger.debug("failed to dump " + allKeys[j]);
                                }
                            }
                        }
                    };
                    threads[i].start();
                }

                for(int i = 0; i < numThreads; i++) {
                    threads[i].join();
                }


                persistData.put(tableName, new HashMap<>());
                logger.info("all Dumping finished");
            }

        } else {
            if (tableName.startsWith("pt-")) {
                FileOutputStream stream = new FileOutputStream(storageDir + File.separator + KeyEncoder.encode(tableName) + File.separator + KeyEncoder.encode(r.key()));
                stream.write(r.toByteArray());
                stream.close();
            } else {
                Map<String, Row> table = data.get(tableName);
                table.put(r.key(), r);
            }
        }
    }
    static void deleteRecursively(File f) {
        if (f.isDirectory()) {
            File[] allFiles = f.listFiles();
            for(int i = 0; i < allFiles.length; i++) {
                deleteRecursively(allFiles[i]);
            }
        }

        f.delete();
    }

    static void returnRecursively(String tableName, File dir, String var2, String var3, Response res) throws Exception {
        File[] allFiles = dir.listFiles();

        for(int i = 0; i < allFiles.length; i++) {
            File f = allFiles[i];
            if (f.isDirectory()) {
                returnRecursively(tableName, f, var2, var3, res);
            } else if ((var2 == null || var2.compareTo(f.getName()) <= 0) && (var3 == null || var3.compareTo(f.getName()) > 0)) {
                res.write(getRow(tableName, f.getName(), true).toByteArray());
                res.write(new byte[]{10});
            }
        }

    }

    static int countRecursively(File dir) throws Exception {
        int acc = 0;
        File[] allFiles = dir.listFiles();

        for(int i = 0; i < allFiles.length; i++) {
            File f = allFiles[i];
            acc += f.isDirectory() ? countRecursively(f) : 1;
        }

        return acc;
    }

    static void findAllKeys(File dir, TreeSet<String> keys) throws Exception {
        File[] allFiles = dir.listFiles();

        for(int i = 0; i < allFiles.length; i++) {
            File f = allFiles[i];
            if (f.isDirectory()) {
                findAllKeys(f, keys);
            } else {
                keys.add(f.getName());
            }
        }
    }

    static int tableSize(String tableName) throws Exception {
        if (!tableName.startsWith("pt-")) {
            Map<String, Row> r = data.get(tableName);
            return r == null ? 0 : r.size();
        } else {
            File f = new File(storageDir + File.separator + KeyEncoder.encode(tableName));
            return f.exists() ? f.listFiles().length : 0;
        }
    }

    public static void main(String[] args) throws Exception{
        if (args.length != 3) {
            System.err.println("Syntax: Worker <port> <storageDir> <coordinatorIP:port>");
            System.exit(1);
        }

        int port = Integer.parseInt(args[0]);
        storageDir = args[1];
        String coordinator = args[2];
        logger.info("KVS Worker (v1.10a Oct 26 2023) starting on port " + port);
        data = new ConcurrentHashMap();
        persistData = new ConcurrentHashMap<>();
        final String id;

        if (!(new File(storageDir)).exists()) {
            (new File(storageDir)).mkdir();
        }

        File idFile = new File(storageDir + File.separator + "id");
        if (idFile.exists()) {
            id = (new Scanner(idFile)).nextLine();
            logger.debug("Using existing ID: " + id);
        } else {
            id = (new Random()).ints(97, 123).limit(5L).collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append).toString();
            logger.debug("Choosing new ID: " + id);
            BufferedWriter writer = new BufferedWriter(new FileWriter(idFile));
            writer.write(id);
            writer.close();
        }

        startPingThread(coordinator, id, port);
        Server.port(port);

        Server.put("/data/:table/:row/:column", (req, res) -> {
            String table = req.params("table");
            String row = req.params("row");
            String col = req.params("column");
            if (table != null && row != null && col != null) {
                logger.info("PUT('" + table + "','" + row + "','" + col + "',[" + req.bodyAsBytes().length + " bytes])");
                createTableIfNecessary(table, false);
                synchronized(data) {
                    Row r = getRow(table, row, false);
                    if (r == null) {
                        r = new Row(row);
                    }

                    r.put(col, req.bodyAsBytes());
                    putRow(table, r, false, false);
                    return "OK";
                }
            } else {
                res.status(401, "Bad request");
                return "Row and column keys must both be present";
            }
        });

        Server.put("/rowData/:table", (req, res) -> {
            String tableName = req.params("table");
            logger.info("Streaming PUT('" + tableName + "')");
            createTableIfNecessary(tableName, false);
            ByteArrayInputStream stream = new ByteArrayInputStream(req.bodyAsBytes());

            while(true) {
                Row r = Row.readFrom(stream);
                if (r == null) {
                    return "OK";
                }

                putRow(tableName, r, false, false);
            }
        });

        Server.put("/data/:table", (req, res) -> {
            String tableName = req.params("table");
            String addUpStr = req.queryParams("addUp");
            boolean addUp = addUpStr != null && addUpStr.equals("true");
            logger.info("requested by " + req.ip() + ":" + req.port());
            logger.info("Streaming SAVE('" + tableName + "')");
            createTableIfNecessary(tableName, true);
            ByteArrayInputStream stream = new ByteArrayInputStream(req.bodyAsBytes());

            while(true) {
                Row r = Row.readFrom(stream);
                if (r == null) {
                    break;
                }
                putRow(tableName, r, true, addUp);
            }
            stream.close();
            return "OK";
        });

        Server.put("/dump", (req, res) -> {
           String tableName = req.queryParams("table");
            logger.info("Streaming DUMP('" + tableName + "')");
            putRow(tableName, null, true, false);
            return "OK";
        });

        Server.get("/", (req, res) -> {
            String page = "<html><head><title>KVS worker</title></head><body>\n";
            page = page + "<h3>KVS worker '" + id + "' (port " + port + ")</h3>\n<table border=\"1\">\n";
            TreeSet<String> allTableNames = new TreeSet<>();
            allTableNames.addAll(data.keySet());
            File[] allFiles = (new File(storageDir)).listFiles();

            for(int i = 0; i < allFiles.length; i++) {
                File f = allFiles[i];
                if (f.isDirectory() && f.getName().startsWith("pt-")) {
                    allTableNames.add(f.getName());
                }
            }

            for (String tableName : allTableNames) {
                if (tableName.equals("pt-crawl")){
                    page = page + "<tr><td><a href=\"/view/" + tableName + "\">" + tableName + "</a></td><td>"
                            + "xxxx" + " key(s)</td></tr>\n";
                }
                page = page + "<tr><td><a href=\"/view/" + tableName + "\">" + tableName + "</a></td><td>" + tableSize(tableName) + " key(s)</td></tr>\n";
            }

            page = page + "</table>\n";
            return page;
        });

        Server.put("/delete/:table/", (req, res) -> {
            String tableName = req.params("table");
            logger.info("DELETE('" + tableName + "')");
            if (data.get(tableName) == null) {
                res.status(404, "Not found");
                return "Table '" + tableName + "' not found";
            } else {
                data.remove(tableName);
                deleteRecursively(new File(storageDir + File.separator + KeyEncoder.encode(tableName)));
                return "OK";
            }
        });

        Server.put("/rename/:table/", (req, res) -> {
            String tableName = req.params("table");
            logger.info("RENAME('" + tableName + "' -> '" + req.body() + "')");
            if (tableName.startsWith("pt-") && !req.body().startsWith("pt-")) {
                res.status(400, "Cannot convert a table from persistent to in-memory");
                return "Cannot convert a table from persistent to in-memory";
            } else {
                if (!tableName.startsWith("pt-")) {
                    if (data.get(tableName) == null) {
                        res.status(404, "Not found");
                        return "Table '" + tableName + "' not found";
                    }

                    if (data.get(req.body()) != null) {
                        res.status(409, "Conflict");
                        return "Table '" + tableName + "' already exists!";
                    }

                    Map<String, Row> table = data.get(tableName);
                    data.put(req.body(), table);
                    data.remove(tableName);
                    if (req.body().startsWith("pt-")) {
                        (new File(storageDir + File.separator + KeyEncoder.encode(req.body()))).mkdirs();

                        for(String key : table.keySet()) {
                            putRow(req.body(), table.get(key), false, false);
                        }
                    }
                } else {
                    Files.move(FileSystems.getDefault().getPath(storageDir, tableName), FileSystems.getDefault().getPath(storageDir, req.body()));
                }

                return "OK";
            }
        });

        Server.put("/saveTo/:table/", (req, res)-> {
            String currentTable = req.params("table");
            logger.info("SAVETOEND('" + currentTable + "' -> '" + req.body() + "')");
            if (currentTable.startsWith("pt-") || !req.body().startsWith("pt-")) {
                res.status(400, "Can only save a in memory table to the end of a persistent table");
                return "Can only save a in memory table to the end of a persistent table";
            }

            if (data.get(currentTable) == null) {
                res.status(404, "Not found");
                return "Table '" + currentTable + "' not found";
            }

            File ptTable = new File(storageDir + File.separator + KeyEncoder.encode(req.body()));
            if (!ptTable.exists()) {
                res.status(404, "Not found");
                return "Table '" + currentTable + "' not found";
            }

            Map<String, Row> table = data.get(currentTable);
            data.remove(currentTable);
            for (Row r : table.values()) {
                File file = new File(storageDir + File.separator + KeyEncoder.encode(req.body()) + File.separator + KeyEncoder.encode(r.key()));
                boolean fileExists = file.exists();
                if (fileExists) {
                    FileOutputStream stream = new FileOutputStream(file, true);
                    stream.write(r.getColumnBytes());
                    stream.close();
                } else {
                    continue;
                }
            }
            return "OK";
        });

        Server.get("/tables", (req, res) -> {
            StringBuilder buffer = new StringBuilder();
            for (String tableName : data.keySet()) {
                buffer.append(tableName).append("\n");
            }
            return buffer.toString();
        });

        Server.get("/view/:table/", (req, res) -> {
            String tableName = req.params("table");
            String startRow = req.queryParams("startRow");
            String page = "<html><head><title>Table view</title></head><body>\n";
            page = page + "<h3>Table " + tableName + "</h3>\n<table border=\"1\">\n";
            Map<String, Row> table = data.get(tableName);
            TreeSet<String> rowNames = new TreeSet<>();
            if (tableName.startsWith("pt-")) {
                findAllKeys(new File(storageDir + File.separator + KeyEncoder.encode(tableName)), rowNames);
            } else {
                rowNames.addAll(table.keySet());
            }

            if (startRow != null) {
                rowNames = (TreeSet<String>)rowNames.tailSet(startRow);
            }

            TreeSet<String> colNames = new TreeSet<>();

            int counter = 0;
            for (String name : rowNames) {
                if (counter == 10)
                    break;
                counter ++;
                colNames.addAll(getRow(tableName, name, true).columns());
            }

            page = page + "<tr><td><b>Key</b>";

            for (String name : colNames)
                page = page + "<td><b>" + name + "</b></td>";

            page = page + "</tr>\n";


            Iterator rowIter = rowNames.iterator();

            for(counter = 0; counter < 10 && rowIter.hasNext(); counter++) {
                String name = (String)rowIter.next();
                Row r = getRow(tableName, name, true);
                page = page + "<tr><td>" + name + "</td>";

                for (String s : colNames) {
                    page = page + "<td>" + r.get(s) + "</td>";
                }

                page = page + "</tr>\n";
            }

            page = page + "</table><p>";

            if (rowIter.hasNext()) {
                page = page + "<a href=\"/view/" + tableName + "?startRow=" + URLEncoder.encode((String)rowIter.next(), "UTF-8") + "\">Next</a>\n";
            }

            page = page + "</body></html>\n";
            return page;
        });

        Server.get("/count/:table/", (req, res) -> {
            int size = tableSize(req.params("table"));
            if (size == 0) {
                res.status(404, "Not found");
                return "Table '" + req.params("table") + "' not found";
            } else {
                return "" + size;
            }
        });

        Server.get("/RowNamesOnly/:table/", (req, res)->{
           String tableName = req.params("table");
            String startRow = req.queryParams("startRow");
            String endRowExclusive = req.queryParams("endRowExclusive");
           byte[] separator = new byte[]{10};
           if (!tableName.startsWith("pt-")) {
               res.status(404, "not supported for in memory tables");
               return "Table '" + tableName + "' not found";
           }

            File f = new File(storageDir + File.separator + KeyEncoder.encode(tableName));
           if (!f.exists()) {
               res.status(404, "Not found");
               return "Table '" + tableName + "' not found";
           }

            File[] allRows = f.listFiles();
            for (File rowFile : allRows) {
                String rowName = rowFile.getName();
                if ((startRow == null || startRow.compareTo(rowName) <= 0) && (endRowExclusive == null || endRowExclusive.compareTo(rowName) > 0)) {
                    Row r = new Row(rowName);
                    r.put("v", "");
                    res.write(r.toByteArray());
                    res.write(separator);
                }
            }
            return null;
        });

        Server.get("/data/:table/", (req, res) -> {
            String tableName = req.params("table");
            String startRow = req.queryParams("startRow");
            String endRowExclusive = req.queryParams("endRowExclusive");
            Map<String, Row> table = data.get(tableName);
            byte[] separator = new byte[]{10};
            if (!tableName.startsWith("pt-")) {
                if (table == null) {
                    res.status(404, "Not found");
                    return "Table '" + tableName + "' not found";
                }

                Iterator rowNameIter = table.keySet().iterator();

                breakpoint:
                while(true) {
                    String name;
                    do {
                        do {
                            if (!rowNameIter.hasNext()) {
                                break breakpoint;
                            }

                            name = (String)rowNameIter.next();
                        } while(startRow != null && startRow.compareTo(name) > 0);
                    } while(endRowExclusive != null && endRowExclusive.compareTo(name) <= 0);

                    res.write(getRow(tableName, name, true).toByteArray());
                    res.write(separator);
                }
            } else {
                File f = new File(storageDir + File.separator + KeyEncoder.encode(tableName));
                if (!f.exists()) {
                    res.status(404, "Not found");
                    return "Table '" + tableName + "' not found";
                }

                returnRecursively(tableName, f, startRow, endRowExclusive, res);
            }

            res.write(separator);
            return null;
        });

        Server.get("/data/:table/:row", (req, res) -> {
            String tableName = req.params("table");
            String rowName = req.params("row");
            String leftLimitStr = req.queryParams("leftLimit");
            String rightLimitStr = req.queryParams("rightLimit");
            logger.info("GETROW('" + tableName + "','" + rowName + "')");
            try {
                if (leftLimitStr != null && rightLimitStr != null) {
                    int leftLimit = Integer.valueOf(leftLimitStr);
                    int rightLimit = Integer.valueOf(rightLimitStr);
                    if (tableName.startsWith("pt-")) {
                        File file = new File(storageDir + File.separator + KeyEncoder.encode(tableName) + File.separator + KeyEncoder.encode(rowName));
                        if (!file.exists()) {
                            throw new KVSException("Row " + rowName + " not found in table '" + tableName + "'", 404);
                        } else {
                            RandomAccessFile randAccessFile = new RandomAccessFile(file, "r");
                            byte[] output;
                            int fileLen = (int) randAccessFile.length();
                            if (fileLen < leftLimit + rightLimit) {
                                output = new byte[fileLen];
                            } else {
                                output = new byte[leftLimit+ rightLimit];
                            }
                            if (leftLimit >= fileLen) {
                                randAccessFile.read(output, 0, fileLen);
                            } else {
                                randAccessFile.read(output, 0, leftLimit);
                                randAccessFile.seek(fileLen - rightLimit);
                                randAccessFile.read(output, leftLimit, rightLimit);
                            }

                            res.bodyAsBytes(output);
                        }
                    } else {
                        throw new IllegalArgumentException("truncated read only supports persistent table");
                    }
                    return null;
                } else {
                    Row r = getRow(tableName, rowName, true);
                    if (r != null) {
                        res.bodyAsBytes(r.toByteArray());
                    } else {
                        res.status(404, "Not found");
                    }

                    return null;
                }
            } catch (KVSException e) {
                logger.debug(e.error);
                res.status(e.statusCode, e.error);
                return e.error;
            }
        });

        Server.get("/version", (var0x, var1x) -> {
            return "Dongzhou's version";
        });

        Server.get("/data/:table/:row/:column", (req, res) -> {
            String tableName = req.params("table");
            String rowName = req.params("row");
            String colName = req.params("column");
            if (tableName != null && rowName != null && colName != null) {
                logger.info("GET('" + tableName + "','" + rowName + "','" + colName + "')");

                try {
                    Row r = getRow(tableName, rowName, true);
                    byte[] colBytes = r != null ? r.getBytes(colName) : null;
                    if (colBytes == null) {
                        throw new KVSException("Column " + colName + " not found in row '" + rowName + "' of table '" + tableName + "'", 404);
                    } else {
                        logger.debug("Returning a " + colBytes.length + "-byte value");
                        res.bodyAsBytes(colBytes);
                        return null;
                    }
                } catch (KVSException e) {
                    logger.debug(e.error);
                    res.status(e.statusCode, e.error);
                    return e.error;
                }
            } else {
                res.status(401, "Bad request");
                return "Row and column keys must both be present and be alphanumeric";
            }
        });
    }

    static final class KVSException extends Exception {
        final String error;
        final int statusCode;

        public KVSException(String errorName, int code) {
            super(errorName);
            this.error = errorName;
            this.statusCode = code;
        }
    }
}