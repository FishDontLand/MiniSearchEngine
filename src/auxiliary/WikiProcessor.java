//package auxiliary;
//
//import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
//import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
//import org.apache.commons.text.StringEscapeUtils;
//
//import com.fasterxml.jackson.databind.JsonNode;
//import com.fasterxml.jackson.databind.ObjectMapper;
//
//import java.io.FileInputStream;
//import java.io.IOException;
//import java.nio.charset.StandardCharsets;
//import java.util.regex.Pattern;
//import java.util.regex.Matcher;
//import java.util.ArrayList;
//import java.net.URI;
//
//import org.jsoup.Jsoup;
//import org.jsoup.nodes.Document;
//import org.jsoup.nodes.Element;
//import org.jsoup.select.Elements;
//
//import cis5550.tools.Hasher;
//import cis5550.kvs.Row;
//import cis5550.kvs.KVSClient;
//
//public class WikiProcessor {
//    private static void processEntryContent(int num, TarArchiveInputStream tarInput) throws IOException {
//        if (num < 100) {
//            return;
//        }
//        KVSClient kvs = new KVSClient("localhost:8000");
//        byte[] buffer = new byte[1048576];
//        StringBuilder jsonBuffer = new StringBuilder();
//        int bytesRead;
//        ObjectMapper objectMapper = new ObjectMapper();
//
//        while ((bytesRead = tarInput.read(buffer, 0, buffer.length)) != -1) {
//            String chunk = new String(buffer, 0, bytesRead, StandardCharsets.UTF_8);
//
//            for (char c : chunk.toCharArray()) {
//                jsonBuffer.append(c);
//
//                if (c == '\n') {
//                    String jsonLine = jsonBuffer.toString().trim();
//                    if (!jsonLine.isEmpty()) {
//                        JsonNode jsonNode = objectMapper.readTree(jsonLine);
//                        try {
//                            URI oldUri = new URI(jsonNode.get("url").asText());
//                            int portNumber = 443;
//                            if (oldUri.getScheme().equals("http")) {
//                                portNumber = 80;
//                            }
//                            URI newUri = new URI(oldUri.getScheme(), oldUri.getUserInfo(), oldUri.getHost(),
//                                    portNumber, oldUri.getPath(), oldUri.getQuery(), oldUri.getFragment());
//
//                            // doc url
//                            String url = newUri.toString();
//
//                            Document document = Jsoup.parse(jsonNode.get("article_body").toString());
//                            Elements links = document.select("a");
//
//                            int count = 0;
//                            String page = StringEscapeUtils.unescapeHtml4(document.select("title").toString()) + "\n" + "<p>" + jsonNode.get("abstract").asText() + "</p>\n";
//                            // 100 child url
//                            for (Element link : links) {
//                                // System.out.println(link.toString().replace("\\&quot;", ""));
//                                page += StringEscapeUtils.unescapeHtml4(link.toString().replace("\\&quot;", ""))  + "\n" ;
//                                count++;
//                                if (count >= 100) {
//                                    break;
//                                }
//                            }
//
//                            Row row = new Row(Hasher.hash(url));
//                            row.put("url", url);
//                            row.put("responseCode", String.valueOf(200));
//                            row.put("contentType", String.valueOf("text/html"));
//                            row.put("page", page);
//                            row.put("length", String.valueOf(page.length()));
//                            kvs.putRow("pt-crawl-wikipedia", row);
//
//                        } catch (Exception e) {
//                            // TODO: handle exception
//                        }
//                    }
//                    jsonBuffer.setLength(0);
//                }
//            }
//        }
//    }
//
//    public static void main(String[] args) {
//        String tarFilePath = "/Volumes/EXT_SSD/enwiki-NS0-20231120-ENTERPRISE-HTML.json.tar";
//        Pattern pattern = Pattern.compile("_([0-9]+)\\.");
//        try (FileInputStream fis = new FileInputStream(tarFilePath);
//                TarArchiveInputStream tarIn = new TarArchiveInputStream(fis)) {
//
//            TarArchiveEntry entry;
//            while ((entry = tarIn.getNextTarEntry()) != null) {
//                String entryName = entry.getName();
//                Matcher matcher = pattern.matcher(entryName);
//                System.out.println("Entry name: " + entryName);
//                System.out.println("- Size in bytes: " + entry.getSize());
//                int currentFileNumber = 0;
//                if (matcher.find()) {
//                    currentFileNumber = Integer.parseInt(matcher.group(1));
//                    System.out.println(String.format("- Progress: %.2f%%", (double) currentFileNumber / 237 * 100));
//                }
//                long startTime = System.nanoTime();
//                processEntryContent(currentFileNumber, tarIn);
//                long endTime = System.nanoTime();
//                double timeDeltaSeconds = (endTime - startTime) / 1e9;
//                System.out.println("Time taken: " + timeDeltaSeconds + " seconds");
//            }
//
//        } catch (IOException e) {
//            e.printStackTrace();
//        }
//    }
//}
