package cis5550.test;

import cis5550.external.PorterStemmer;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;

import java.io.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class mytest {
    public static void main(String[] args) throws Exception{
        File dir = new File("C:/Users/dongz/Documents/CIS555/worker6/pt-cleanCrawl");
        File[] rowFiles = dir.listFiles();
        long start = System.currentTimeMillis();
        for (int i = 0; i < 1000; i++) {
            FileInputStream stream = new FileInputStream(rowFiles[i]);
            Row r = Row.readFrom(stream);
        }
        long end = System.currentTimeMillis();
        System.out.println(end - start);

        start = System.currentTimeMillis();
        for (int i = 0; i < 1000; i++) {
            FileInputStream stream = new FileInputStream(rowFiles[i]);

        }
        end = System.currentTimeMillis();
        System.out.println(end - start);
    }
}
