package cis5550.test;

import cis5550.external.PorterStemmer;
import cis5550.tools.Hasher;

import java.io.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class mytest {
    public static void main(String[] args) throws Exception{
        PorterStemmer stemmer = new PorterStemmer();
        String word = "travel";
        stemmer.add(word.toCharArray(), word.length());
        stemmer.stem();
        System.out.println(stemmer);
    }
}
