import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.function.Consumer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

public class CacheHelper {
    public final static String PATH_R_REGEX = "part-r-[0-9]{5}";

    public static void loadFilesInDir(Configuration conf, String dir, Consumer<String> handleLine)
            throws IOException, URISyntaxException {
        FileSystem fs = FileSystem.get(new URI(dir), conf);
        Path dirPath = new Path(dir);
        FileStatus[] statuses = fs.globStatus(new Path(dirPath, "part-r-*"));
        for (FileStatus status : statuses) {
            FSDataInputStream in = fs.open(status.getPath());
            System.out.println(status.getPath().toString());
            try (FSDataInputStream reader = in) {
                String line;
                while ((line = reader.readLine()) != null) {
                    handleLine.accept(line);
                }
            }
        }
    }

}