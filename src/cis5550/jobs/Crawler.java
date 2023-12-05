package cis5550.jobs;

import cis5550.flame.*;
import cis5550.kvs.*;
import cis5550.tools.Hasher;
import cis5550.tools.URLParser;

import java.io.InputStream;
import java.net.*;
import java.time.LocalTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Crawler {

    public static List<String> extractUrls(String htmlContent, double ratio) {
        Random random = new Random();
        List<String> urls = new ArrayList<>();
        // Regular expression to match URLs within anchor tags
        Pattern pattern = Pattern.compile("<a .*?>", Pattern.DOTALL);
        Pattern hrefPattern = Pattern.compile("href=\"(.+?)\"");
        Matcher matcher = pattern.matcher(htmlContent);

        while (matcher.find()) {
            String tag = matcher.group(0);
            Matcher hrefMatcher = hrefPattern.matcher(tag);
            if (hrefMatcher.find() && random.nextDouble(1.0) < ratio) {
                urls.add(hrefMatcher.group(1));
            }
        }

        return urls;
    }


    public static String normalizeUrl(String baseUrl, String link) {
        try {
            String[] parsedBaseUrl = URLParser.parseURL(baseUrl);
            String[] parsedLink = URLParser.parseURL(link);

            // Use protocol and host from baseUrl if missing in link
            String protocol = (parsedLink[0] != null) ? parsedLink[0] : parsedBaseUrl[0];
            String host = (parsedLink[1] != null) ? parsedLink[1] : parsedBaseUrl[1];

            // Default to port 80 if missing
            String port = protocol.equals("http") ? "80" : "443";

            // Handling relative paths
            String path = parsedLink[3];
            if (!path.startsWith("/")) {
                path = new URL(new URL(baseUrl), path).getPath(); // Resolve relative path against baseUrl
            }

            // Construct normalized URL
            return protocol + "://" + host + ":" + port + path;
        } catch (Exception e) {
//            e.printStackTrace();
            return null;
        }
    }

    public static Map<String, Object> checkResource(String urlString) {
        Map<String, Object> result = new HashMap<>();
        HttpURLConnection connection = null;
        try {
            URI uri = new URI(urlString);
            URL url = uri.toURL();
            connection = (HttpURLConnection) url.openConnection();
            connection.setRequestMethod("HEAD");
            connection.setRequestProperty("User-Agent", "cis5550-crawler"); // Set User-Agent header
            connection.setRequestProperty("Accept-Language", "en");
            connection.setConnectTimeout(250); // 5 seconds connect timeout
            connection.setReadTimeout(500); // 10 seconds read timeout
            connection.setInstanceFollowRedirects(false); // Disable automatic redirection


            int responseCode = connection.getResponseCode();
            String contentLanguage = connection.getHeaderField("Content-Language");
            if (contentLanguage != null && !contentLanguage.startsWith("en")) {
                result.put("responseCode", 800);
                result.put("length", 0);
                result.put("contentType", "non english content");
                connection.disconnect();
                return result;
            }
            result.put("responseCode", responseCode);
            int contentLength = connection.getContentLength();
            if (contentLength > 500000) {
                result.put("length", 0);
                result.put("responseCode", 802);
                System.err.println("content too large 802: " + contentLength + " url: " + url);
            } else {
                result.put("length", contentLength);
            }

            String contentType = connection.getContentType();
            if (contentType == null) {
                result.put("contentType", "");
            } else {
                result.put("contentType", contentType.split(";")[0]);
            }

            if (responseCode >= 300 && responseCode <= 308) {  // Checking for redirect status codes
                String location = connection.getHeaderField("Location");
                result.put("location", location);
            }

        } catch (SocketTimeoutException e) {
            System.err.println("Timeout reached: " + e.getMessage());
            result.put("responseCode", 801);
            result.put("length", 0);
            result.put("contentType", "timeout");
            return result;
            // Handle the timeout case as needed
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
        return result;
    }

    private static boolean matchPath(String pattern, String path) {
        // If the pattern ends with a '$', it should be an exact match
        boolean exactMatch = pattern.endsWith("$");
        if (exactMatch) {
            pattern = pattern.substring(0, pattern.length() - 1); // Remove the '$' from the end
        }

        // Replace '*' wildcard with '.*' for regex pattern matching
        pattern = pattern.replace("*", ".*");

        if (exactMatch) {
            // Add '$' at the end of the pattern to ensure the URL ends exactly as specified
            pattern += "$";
        }

        // Ensure the pattern starts with '^' for a match at the beginning of the path
        if (!pattern.startsWith("^")) {
            pattern = "^" + pattern;
        }

        // Match the path against the pattern
        return path.matches(pattern);
    }
    public static boolean isUrlAllowed(Map<String, String> hostParams , String userAgent, String urlPath) throws Exception {
        if (urlPath.contains(":")) {
            return false;
        }
        String robotsContent = hostParams.get("robotsTxt");

        if (robotsContent == null || robotsContent.isEmpty()) {
            return true; // No robots.txt means all URLs are allowed
        }

        List<String> disallowList = new ArrayList<>();
        List<String> allowList = new ArrayList<>();
        int crawlDelaySeconds = 1;
        boolean userAgentMatches = false;

        String[] lines = robotsContent.split("\n");
        for (String line : lines) {
            line = line.trim();
            if (line.toLowerCase().startsWith("user-agent")) {
                if (userAgentMatches) { // Finish the previous user-agent block
                    break;
                }
                userAgentMatches = line.toLowerCase().contains(userAgent.toLowerCase()) || line.contains("*");
            } else if (userAgentMatches) {
                if (line.toLowerCase().startsWith("disallow")) {
                    disallowList.add(line.substring("disallow:".length()).trim());
                } else if (line.toLowerCase().startsWith("allow")) {
                    allowList.add(line.substring("allow:".length()).trim());
                } else if (line.toLowerCase().startsWith("crawl-delay")) {
                    try {
                        crawlDelaySeconds = Integer.parseInt(line.substring("crawl-delay:".length()).trim());
                        hostParams.put("crawlDelay", String.valueOf(crawlDelaySeconds));
                    } catch (NumberFormatException e) {
                        System.err.println("Invalid Crawl-delay value in robots.txt.");
                    }
                }
            }
        }

        // Check disallowed paths first
        for (String disallow : disallowList) {
            if (matchPath(disallow, urlPath)) {
                return false; // URL is disallowed
            }
        }

        // Check allowed paths
        for (String allow : allowList) {
            if (matchPath(allow, urlPath)) {
                return true; // URL is allowed
            }
        }

        return true; // Default allow if no rules match
    }

    public static <URL> void run(FlameContext context, String[] args) throws Exception {

        // Check if the argument array contains a seed URL
        if (args == null || args.length < 1) {
            // Output an error message if the argument array doesn't contain a single element 30968
            context.output("Error: Invalid number of arguments. A single seed URL is expected.");
            return;
        }

        String baseUrl = normalizeUrl("", args[0]);

        FlameRDD urlQueue = context.parallelize(Arrays.asList(args));
        FlameRDD tmpRdd = urlQueue;
        while (true) {
            int urlCount = urlQueue.count();
            if (urlCount == 0) {
                break;
            }
            LocalTime currentTimePrint = LocalTime.now();
            System.out.println(currentTimePrint + " urlQueue count: " + urlCount);
            final double sampleRatio;
            if (urlCount > 100) {
                sampleRatio = 100.0 / urlCount;
                System.out.println("sampleRatio: " + sampleRatio);
            } else {
                sampleRatio = 1.0;
            }
            urlQueue = tmpRdd.flatMap(url -> {
                ConcurrentHashMap<String, Map<String, String>> hostCache = context.getMapCache();
                ConcurrentHashMap<String, String> linkCache = context.getCache();
                KVSClient client = context.getKVS();
                System.out.println("Start of urlQueue.flatMap");
                List<String> newUrls = new ArrayList<>();

                try {
                    System.out.println("input url: " + url);
                    String normalizedUrl = normalizeUrl(baseUrl, url);
//                    System.out.println("normalizedUrl:· " + normalizedUrl);
                    assert normalizedUrl != null;
                    if (!normalizedUrl.startsWith("http")) {
                        System.out.println("not start with http");
                        return newUrls;
                    }
                    URI uri = new URI(normalizedUrl);
                    String hostName = uri.toURL().getHost();

                    Map<String, String> hostParams = hostCache.get(Hasher.hash(hostName));
                    if (hostParams == null) {
                        hostParams = new HashMap<>();
                        hostCache.put(Hasher.hash(hostName), hostParams);
                    }
                    String urlPath = uri.toURL().getPath();

                    // Fetch robots.txt if it's not already fetched
                    if (hostParams.get("robotsTxt") == null) {
                        HttpURLConnection connection = (HttpURLConnection) new URI("http://" + hostName + "/robots.txt").toURL().openConnection();
                        connection.setRequestProperty("User-Agent", "cis5550-crawler"); // Set User-Agent header
                        connection.setRequestMethod("GET");
                        connection.setConnectTimeout(250); // 5 seconds connect timeout
                        connection.setReadTimeout(500); // 10 seconds read timeout
                        connection.setRequestProperty("Accept-Language", "en");

                        int responseCode = connection.getResponseCode();
                        if (responseCode == 200) {
                            InputStream inputStream = connection.getInputStream();
                            String robotsTxtContent = new String(inputStream.readAllBytes());
                            hostParams.put("robotsTxt", robotsTxtContent);
                        }
                        connection.disconnect();
                    }
                    if (!isUrlAllowed(hostParams, "cis5550-crawler", urlPath)) {
                        System.out.println("robot blocked" + urlPath);
                        return newUrls; // URL is disallowed by robots.txt
                    }
                    if (urlPath.contains(".jpg") || urlPath.contains(".jpeg") || urlPath.contains(".gif") || urlPath.contains(".png") || urlPath.contains(".txt") || urlPath.contains(".pdf")) {
                        System.out.println("file type blocked" + urlPath);
                        return newUrls;
                    }
                    String hashedUrl = Hasher.hash(normalizedUrl);
                    if (linkCache.containsKey(hashedUrl)) {
//                        System.out.println("duplicated H: " + hashedUrl + " duplicated N: " + normalizedUrl);
                        System.out.println("duplicated");
                        return newUrls; // If the URL is already crawled, return an empty list
                    }
                    if (hostParams.get("lastAccessTime") != null) {
                        long lastAccessTime = Long.parseLong(hostParams.get("lastAccessTime"));
                        long currentTime = System.currentTimeMillis();
                        long delayMills = 100; // TODO
                        if (hostParams.get("crawlDelay") != null) {
                            delayMills = (long) (Float.parseFloat(hostParams.get("crawlDelay")) * 1000);
                        }
                        // if wait too long, abort the current iteration
                        if (currentTime - lastAccessTime < delayMills - 500) {
                            System.out.println("abort accessing " + url + ", need to wait more than 500 ms");
                            return newUrls;
                        }

                        if (currentTime - lastAccessTime < delayMills) {
                            long shouldWaitMS = delayMills - (currentTime - lastAccessTime);
                            System.out.println("crawlDelay: " + shouldWaitMS);
                            try {
                                Thread.sleep(shouldWaitMS); // This will pause the current thread for 'x' milliseconds
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt(); // This restores the interrupted status after catching InterruptedException
//                                e.printStackTrace();
                            }
                            System.out.println("finish crawlDelay");
//                            newUrls.add(url); // Reattempt this URL in the next round 30495 30554
//                            return newUrls;
                        }
                    }

                    Map<String, Object> checkResult = checkResource(normalizedUrl);
                    int responseCode = (int) checkResult.get("responseCode");
                    String contentType = (String) checkResult.get("contentType");
                    int length = (int) checkResult.get("length");

                    // save response code to avoid loop
                    Row row = new Row(hashedUrl);
                    row.put("responseCode", String.valueOf(responseCode));
                    if (contentType != null) {
                        row.put("contentType", contentType);
                    }
                    row.put("length", String.valueOf(length));
                    row.put("url", normalizedUrl);
//                    client.putRow("pt-crawl", row);  // Saving the status code

                    if (responseCode >= 300 && responseCode <= 308) {  // Handling redirect
                        String location = (String) checkResult.get("location");
                        client.putRow("pt-crawl", row);
                        linkCache.put(row.key(), "");
                        newUrls.add(location);
                    } else if (responseCode == 200) {  // Proceed for 200 OK
                        // Issue a GET after HEAD 200
                        HttpURLConnection connection = (HttpURLConnection) uri.toURL().openConnection();
                        connection.setRequestMethod("GET");
                        connection.setRequestProperty("User-Agent", "cis5550-crawler"); // Set User-Agent header
                        connection.setConnectTimeout(250); // 5 seconds connect timeout 3030
                        connection.setReadTimeout(500); // 10 seconds read timeout
                        long start = System.currentTimeMillis();
                        responseCode = connection.getResponseCode();
                        long end = System.currentTimeMillis();
                        System.out.println("time spent to fetch page content: " + (end - start));
                        if (responseCode == 200) {
                            InputStream inputStream = connection.getInputStream();

                            // Process content
                            String pageContent = new String(inputStream.readAllBytes());

                            row.put("responseCode", String.valueOf(responseCode));
                            row.put("contentType", String.valueOf(contentType));
                            row.put("length", String.valueOf(length));
                            if (contentType.equals("text/html")) {
                                row.put("page", pageContent);
                            }
                            client.putRow("pt-crawl", row);
                            linkCache.put(row.key(), "");

                            // Extract URL
//                            start = System.currentTimeMillis();
                            List<String> extractedUrls = extractUrls(pageContent, sampleRatio);
//                            end = System.currentTimeMillis();
//                            System.out.println("extract urls takes: " + (end - start));
                            for (String extractedUrl : extractedUrls) {
                                String normalizedExtractedUrl = normalizeUrl(baseUrl, extractedUrl);
                                if (normalizedExtractedUrl == null) {
//                                    System.out.println("null normalizedExtractedUrl");
                                    continue;
                                }
                                String hashedExtractedUrl = Hasher.hash(normalizedExtractedUrl);
                                if (linkCache.containsKey(hashedExtractedUrl)) {
//                                    System.out.println("duplicated before insert ");
//                                    System.out.println("duplicated before insert " + normalizedExtractedUrl);
//                                    System.out.println("duplicated before insert " + hashedExtractedUrl);
                                    continue;
                                }
                                newUrls.add(extractedUrl);
                            }
                            System.out.println("finish handling " + newUrls.size() + " " + url);
                        }
                        connection.disconnect();
                    } else {
                        client.putRow("pt-crawl", row);
                        linkCache.put(row.key(), "");
                    }
                    hostParams.put("lastAccessTime", String.valueOf(System.currentTimeMillis()));
                } catch (Exception e) {
                    System.out.println("e: " + e.getMessage());
//                    e.printStackTrace();
                }
                return newUrls;
            });
            tmpRdd.destroy();
            tmpRdd = urlQueue;
        }
    }
}

