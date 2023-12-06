package auxiliary;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;


public class DocShuffle {
public static void main(String[] args) {
        String dir1 = "worker1/pt-crawl";
        String dir2 = "worker2/pt-crawl";
        String dir3 = "worker3/pt-crawl";
        String dir4 = "worker4/pt-crawl";
        String dir5 = "worker5/pt-crawl";
        int i = 0;
        try {
            Files.walk(Paths.get(dir1))
                    .filter(Files::isRegularFile)
                    .forEach(filePath -> {
                        String fileName = filePath.getFileName().toString();
                        String firstFiveChars = fileName.substring(0, 5);
                        try {
                            if ("aaaaa".compareTo(firstFiveChars) <= 0 && "fffff".compareTo(firstFiveChars) > 0) {
                                
                            } else if ("fffff".compareTo(firstFiveChars) <= 0 && "kkkkk".compareTo(firstFiveChars) > 0) {
                                Files.move(filePath, Paths.get(dir2, fileName), StandardCopyOption.REPLACE_EXISTING);
                            } else if ("kkkkk".compareTo(firstFiveChars) <= 0 && "ppppp".compareTo(firstFiveChars) > 0) {
                                Files.move(filePath, Paths.get(dir3, fileName), StandardCopyOption.REPLACE_EXISTING);
                            } else if ("ppppp".compareTo(firstFiveChars) <= 0 && "uuuuu".compareTo(firstFiveChars) > 0) {
                                Files.move(filePath, Paths.get(dir4, fileName), StandardCopyOption.REPLACE_EXISTING);
                            } else {
                                Files.move(filePath, Paths.get(dir5, fileName), StandardCopyOption.REPLACE_EXISTING);
                            }
                        } catch (IOException e) {
                            e.printStackTrace();
                        }
                    });
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
