package cis5550.test;

import cis5550.external.PorterStemmer;
import cis5550.tools.Hasher;

import java.io.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class mytest {
    public static void main(String[] args) throws Exception{
        RandomAccessFile file = new RandomAccessFile("testFile.txt", "r");
        byte[] x1 = new byte[8];
        file.read(x1, 0, 5);
        file.seek(file.length() - 3);
        file.read(x1, 5, 3);
        System.out.println(new String(x1));
    }
}
