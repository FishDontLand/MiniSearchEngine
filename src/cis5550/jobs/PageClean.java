package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.kvs.KVSClient;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;

public class PageClean {

    public static void run(FlameContext ctx, String[] args) throws Exception {
        // get page and url
        ctx.fromTable("pt-crawl", r -> {
            KVSClient client = ctx.getKVS();
            String url = r.get("url");
            String page = r.get("page");
            if (url != null && page != null) {
                // remove useless sections
                Pattern patternToRemove = Pattern.compile("<style.*?>.*?</style>|<script.*?>.*?</script>", Pattern.DOTALL);
                String cleanPage = patternToRemove.matcher(page).replaceAll(" ");
                // remove tags
                cleanPage = Pattern.compile("<.*?>", Pattern.DOTALL).matcher(cleanPage).replaceAll(" ");
                // remove punctuations and CRLF
                cleanPage = Pattern.compile("[\r\n\t\\p{Punct}]").matcher(cleanPage).replaceAll(" ");
                // remove extra space
                cleanPage = Pattern.compile(" +").matcher(cleanPage).replaceAll(" ");
                client.put("pt-cleanCrawl", r.key(), "value", cleanPage);
            }
            return null;
        });
    }
};
