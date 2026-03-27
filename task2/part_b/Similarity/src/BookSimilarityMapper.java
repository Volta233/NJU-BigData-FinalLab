import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.KeyValueTextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class BookSimilarityMapper extends Mapper<Object, Text, Text, Text> {
    private static class BookMetadata {
        Set<String> authors = new HashSet<>();
        Set<String> tags = new HashSet<>();
        int year;
    }

    private Map<String, BookMetadata> bookData = new HashMap<>();
    private int maxYearDiff = 0;
    private int userCount = 0;

    @Override
    protected void setup(Context context) throws IOException {
        // 加载书籍元数据
        try {
            loadBooks(context, context.getConfiguration());
            // 加载标签数据
            loadTags(context, context.getConfiguration());
            // 加载用户总数
            loadUserCount(context, context.getConfiguration());
            // 计算最大年份差
            calculateYearRange();
        } catch (IOException e) {
            throw e;
        } catch (URISyntaxException e) {
            e.printStackTrace();
        }
    }

    private void loadBooks(Context context, Configuration conf) throws IOException, URISyntaxException {
        String booksSimplifiedDir = conf.get(BookSimilarityDriver.BOOKS_SIMPLIFIED_KEY);
        if (booksSimplifiedDir == null) throw new IOException("books null");
        CacheHelper.loadFilesInDir(conf, booksSimplifiedDir, (line) -> {
            String[] parts = line.split(",");
            if (parts.length < 7)
                return;
            String bookId = parts[0].trim();
            BookMetadata meta = new BookMetadata();
            meta.authors.addAll(Arrays.asList(parts[4].split(";"))); // 按分号分隔作者
            try {
                meta.year = Integer.parseInt(parts[5].trim().replaceAll("[^0-9]", ""));// 移除s
            } catch (NumberFormatException e) {
                return;
            }

            bookData.put(bookId, meta);

        });
    }

    private void loadUserCount(Context context, Configuration conf) throws IOException, URISyntaxException {
        String userCountDir = conf.get(BookSimilarityDriver.USER_COUNT_KEY);
        CacheHelper.loadFilesInDir(conf, userCountDir, (line) -> {
            line = line.trim();
            userCount = Integer.parseInt(line);
        });
    }

    private void loadTags(Context context, Configuration conf) throws IOException, URISyntaxException {
        String bookTagsFlattenedPath = conf.get(BookSimilarityDriver.BOOK_TAGS_FLATTENED_KEY);
        CacheHelper.loadFilesInDir(conf, bookTagsFlattenedPath, (line) -> {
            String[] fields = line.split("\t");
            if (fields.length < 2)
                return;
            String bookId = fields[0].trim();
            BookMetadata meta = bookData.getOrDefault(bookId, new BookMetadata());
            Set<String> tags = new HashSet<>();
            for (String tagEntry : fields[1].split(",")) {
                String tagId = tagEntry.split(":")[0].trim();
                tags.add(tagId);
            }
            meta.tags = tags;
            bookData.put(bookId, meta);

        });
    }

    private void calculateYearRange() {
        int minYear = bookData.values().stream().mapToInt(m -> m.year).min().orElse(0);
        int maxYear = bookData.values().stream().mapToInt(m -> m.year).max().orElse(0);
        maxYearDiff = Math.max(maxYear - minYear, 1); // 避免除零
    }

    @Override
    public void map(Object key, Text value, Context context)
            throws IOException, InterruptedException {
        String[] parts = value.toString().split("\t");
        if (parts.length != 2) {
            System.err.println("part len not 2");
            return;
        }
        String[] bookPair = parts[0].split(",");
        if (bookPair.length < 2) {
            System.err.println("bookPair len not 2");
            return;
        }
        int appearCount = Integer.parseInt(parts[1]);
        String book1 = bookPair[0].trim();
        String book2 = bookPair[1].trim();

        BookMetadata meta1 = bookData.get(book1);
        BookMetadata meta2 = bookData.get(book2);
        if (meta1 == null || meta2 == null)
            return;

        // 计算相似度
        double tagSim = jaccard(meta1.tags, meta2.tags);
        double authorSim = jaccard(meta1.authors, meta2.authors);
        double yearSim = 1.0 - (Math.abs(meta1.year - meta2.year) / (double) maxYearDiff);

        // 融合计算
        double similarity = 0.25 * ((double) appearCount / (double) userCount + tagSim + authorSim + yearSim);
        // 输出结果
        context.write(
                new Text(parts[0]),
                new Text(String.format("%.4f", similarity)));
    }

    private double jaccard(Set<String> setA, Set<String> setB) {
        Set<String> intersection = new HashSet<>(setA);
        intersection.retainAll(setB);
        if (intersection.isEmpty())
            return 0.0;
        double union = setA.size() + setB.size() - intersection.size();
        return intersection.size() / union;
    }
}