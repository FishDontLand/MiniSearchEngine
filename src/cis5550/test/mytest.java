package cis5550.test;

import cis5550.tools.Hasher;

import java.io.File;
import java.io.FileInputStream;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class mytest {
    public static void main(String[] args) throws Exception{
        Pattern patternToRemove = Pattern.compile("<style.*?>.*?</style>|<script.*?>.*?</script>|<a .*?>.*?</a>", Pattern.DOTALL);
        FileInputStream inputStream = new FileInputStream(new File("testPage.txt"));
        byte[] allBytes = inputStream.readAllBytes();
        String page = new String(allBytes);
        String cleanPage = patternToRemove.matcher(page).replaceAll(" ");
        System.out.println("gg");
    }
}
