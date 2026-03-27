import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.StringUtils;
import org.apache.log4j.Logger;

import java.io.*;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.*;
import java.util.stream.Collector;
import java.util.stream.Collectors;

public class GenW1 {

    // 作业1：计算类簇与图书的匹配分数
    public static class ClusterScoreMapper extends Mapper<Object, Text, IntWritable, Text> {

        private static class BookMetadata {
            Set<String> authors = new HashSet<>();
            Set<String> tags = new HashSet<>();
            int year;
        }

        private Map<Integer, BookMetadata> bookData = new HashMap<>();
        private int maxYearDiff = 0;

        // 从 books_simplified 加载书籍元数据
        private void loadBooks(Context context, Configuration conf) throws IOException, URISyntaxException {
            String booksSimplifiedDir = conf.get(RecommendDriver.BOOKS_SIMPLIFIED_KEY);
            if (booksSimplifiedDir == null)
                throw new IOException("books null");
            CacheHelper.loadFilesInDir(conf, booksSimplifiedDir, (line) -> {
                String[] parts = line.split(",");
                if (parts.length < 7)
                    return;
                // 跳过标题行
                if (parts[0].trim().equals("book_id"))
                    return;
                int bookId = Integer.parseInt(parts[0].trim());
                BookMetadata meta = new BookMetadata();
                meta.authors.addAll(Arrays.asList(parts[4].split(";"))); // 按分号分隔作者
                try {
                    meta.year = Integer.parseInt(parts[5].trim().replaceAll("[^0-9]", ""));// 移除s
                } catch (NumberFormatException e) {
                    return;
                }

                bookData.put(bookId, meta);

            });
            if (bookData.isEmpty()) {
                throw new IOException("book data empty" + booksSimplifiedDir);
            }
        }

        // 从book_tags_flattened 加载tags 元数据
        private void loadTags(Context context, Configuration conf) throws IOException, URISyntaxException {
            String bookTagsFlattenedPath = conf.get(RecommendDriver.BOOK_TAGS_FLATTENED_KEY);
            CacheHelper.loadFilesInDir(conf, bookTagsFlattenedPath, (line) -> {
                String[] fields = line.split("\t");
                if (fields.length < 2)
                    return;
                // 跳过标题行
                if (fields[0].trim().equals("book_id")) {
                    return;
                }
                int bookId = Integer.parseInt(fields[0].trim());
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
        protected void setup(Context context) throws IOException {
            try {
                loadBooks(context, context.getConfiguration());
                loadTags(context, context.getConfiguration());
                calculateYearRange();
            } catch (URISyntaxException e) {
                e.printStackTrace();
                throw new IOException();
            }
        }

        private Map<String, Integer> parseSection(String data, String section) {
            Map<String, Integer> map = new HashMap<>();
            String pattern = section + "=([^;]*)(;|$)";
            java.util.regex.Matcher matcher = java.util.regex.Pattern.compile(pattern).matcher(data);
            if (matcher.find()) {
                Arrays.stream(matcher.group(1).split("\\|"))
                        .forEach(entry -> {
                            String[] kv = entry.split(":");
                            if (kv.length == 2)
                                map.put(kv[0], Integer.parseInt(kv[1]));
                        });
            }
            return map;
        }

        @Override
        // 输入：cluster_preference
        protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            String[] parts = line.split("\t");

            // 读取 clusterId 相关信息
            int clusterId = Integer.parseInt(parts[0]);
            Map<String, Integer> tags = parseSection(parts[1], "tags");
            Map<String, Integer> authors = parseSection(parts[1], "authors");
            Map<String, Integer> years = parseSection(parts[1], "years");

            String yearKey = years.entrySet().stream()
                    .max(Map.Entry.<String, Integer>comparingByValue())
                    .map((e) -> e.getKey())
                    .orElse("0s");

            // 提取代表年份（最高频）
            yearKey = yearKey.replaceAll("[^0-9]", "");
            int representativeYear = Integer.parseInt(yearKey);
            // 输出每本书与 cluster_id 的相似度
            for (int bookId : bookData.keySet()) {
                BookMetadata meta = bookData.get(bookId);
                double tagSim = jaccard(meta.tags, tags.keySet());
                double authorSim = jaccard(meta.authors, authors.keySet());
                double yearSim = 1 - (Math.abs(meta.year - representativeYear) / maxYearDiff);
                double totalSim = (tagSim + authorSim + yearSim) / 3.0;
                context.write(new IntWritable(clusterId),
                        new Text(bookId + "," + String.format("%.4f", totalSim)));
            }
        }

        private double jaccard(Set<String> setA, Set<String> setB) {
            if (setA.isEmpty() && setB.isEmpty())
                return 0.0;
            int intersection = 0;
            for (String s : setA)
                if (setB.contains(s))
                    intersection++;
            int union = setA.size() + setB.size() - intersection;
            return (double) intersection / union;
        }
    }

    public static class ClusterScoreReducer extends Reducer<IntWritable, Text, IntWritable, Text> {
        @Override
        protected void reduce(IntWritable key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            PriorityQueue<BookScore> maxHeap = new PriorityQueue<>((a, b) -> Double.compare(b.score, a.score));

            for (Text val : values) {
                String[] parts = val.toString().split(",");
                if (parts.length != 2)
                    continue;
                try {
                    maxHeap.add(new BookScore(
                            Integer.parseInt(parts[0]),
                            Double.parseDouble(parts[1])));
                } catch (NumberFormatException e) {
                }
            }

            StringBuilder outValue = new StringBuilder();
            for (BookScore bs : maxHeap) {
                outValue.append(String.format("%d,", bs.bookId, bs.score));
            }
            context.write(key, new Text(outValue.toString()));
        }
    }

    // 作业2：生成最终推荐
    public static class UserRecMapper extends Mapper<Object, Text, IntWritable, Text> {
        private Map<Integer, int[]> clusterBooks = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException {
            try {
                //// 加载 R 集合
                // System.out.println("start load R");
                Configuration conf = context.getConfiguration();
                // String rDir = conf.get(RecommendDriver.R_KEY);
                // userBooks = GenR.loadR(rDir, conf);
                // System.out.println("start load cluster book");
                // 加载类簇候选列表
                String clusterBookDir = conf.get(RecommendDriver.CLUSTER_BOOK_SIM_KEY);
                System.out.println("Look at " + clusterBookDir);
                CacheHelper.loadFilesInDir(conf, clusterBookDir, (line) -> {
                    String[] parts = line.split("\t");
                    if (parts.length != 2) {
                        System.out.println("not 2");
                        return;
                    }
                    int clusterId = Integer.parseInt(parts[0]);
                    int[] bookIds = Arrays.stream(parts[1].split(",")).filter(s -> !s.isEmpty())
                            .mapToInt(Integer::parseInt).toArray();
                    // 已按照 book 与 cluster 相似度降序排序
                    clusterBooks.put(clusterId, bookIds);
                });
            } catch (URISyntaxException e) {
                System.out.println("Uri not right");
                throw new IOException();
            } catch (IOException e) {
                throw e;
            }
        }

        private void processClusterData(Text value, Context context)
                throws IOException, InterruptedException {
            String[] parts = value.toString().split("\t");
            if (parts.length != 2)
                return;

            int userId = Integer.parseInt(parts[0]);
            int clusterId = Integer.parseInt(parts[1]);

            int[] empty = new int[0];
            // 获取候选并过滤
            List<Integer> recommendations = Arrays.stream(clusterBooks.getOrDefault(clusterId, empty))
                    .boxed()
                    .collect(Collectors.toList());

            // 1 代表 cluster 中推荐书籍
            context.write(new IntWritable(userId),
                    new Text("1+" + StringUtils.join(",", recommendations)));
        }

        private void processTask4RData(Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();
            String[] parts = line.split("\t");
            int userId = Integer.parseInt(parts[0]);
            if (parts[1].endsWith(",")) {
                parts[1] = parts[1].substring(0, parts[1].length() - 1);
            }
            context.write(new IntWritable(userId), new Text("2+" + parts[1]));
        }

        // 输入：user_cluster/R
        // 输出：user_id book_id1, book_id2, .....
        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            // 获取当前处理的文件split信息
            String fileSplit = context.getInputSplit().toString();
            {
                // 检查split信息是否包含特定字符串
                if (fileSplit.contains("cluster")) {
                    // 执行cluster相关的处理逻辑
                    processClusterData(value, context);
                } else if (fileSplit.contains("task4_R")) {
                    // 执行task4_R相关的处理逻辑
                    processTask4RData(value, context);
                }
            }

        }
    }

    public static class UserRecReducer extends Reducer<IntWritable, Text, IntWritable, Text> {

        @Override
        protected void reduce(IntWritable key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            // 用于存储1+开头的推荐书籍
            List<String> clusterRecommendations = new ArrayList<>();
            // 用于存储2+开头的用户已有书籍
            Set<String> userExistingBooks = new HashSet<>();

            // 分类处理所有值
            for (Text value : values) {
                String valStr = value.toString();
                if (valStr.startsWith("1+")) {
                    // 处理cluster推荐书籍
                    String[] books = valStr.substring(2).split(",");
                    for (String book : books) {
                        if (!book.trim().isEmpty()) {
                            clusterRecommendations.add(book.trim());
                        }
                    }
                } else if (valStr.startsWith("2+")) {
                    // 处理用户已有书籍
                    String[] books = valStr.substring(2).split(",");
                    for (String book : books) {
                        if (!book.trim().isEmpty()) {
                            userExistingBooks.add(book.trim());
                        }
                    }
                }
            }

            // 计算差集：cluster推荐但用户没有的书籍
            List<String> finalRecommendations = clusterRecommendations;
            finalRecommendations.removeAll(userExistingBooks);
            finalRecommendations = finalRecommendations.stream().limit(10+userExistingBooks.size()).collect(Collectors.toList());

            // 输出结果
                context.write(key, new Text(String.join(",", finalRecommendations)));
        }
    }

    // 辅助类
    static class ClusterPreference {
        Set<String> tags;
        Set<String> authors;
        int representativeYear;

        public ClusterPreference(Set<String> t, Set<String> a, int y) {
            tags = t;
            authors = a;
            representativeYear = y;
        }
    }

    static class BookScore {
        int bookId;
        double score;

        public BookScore(int b, double s) {
            bookId = b;
            score = s;
        }

    }

    // 作业执行
    public static boolean run(String booksSimplifiedPath, String bookTagsFlattened, String userClusterPath,
            String clusterPrefPath, String rPath, String outputPathPrefix) throws Exception {
        // 第一阶段：计算类簇候选
        Configuration conf1 = new Configuration();
        String clusterBookSimSuffix = "_cluster_book_sim";
        String job1OutPath = outputPathPrefix + clusterBookSimSuffix;
        String job2OutPath = outputPathPrefix;
        conf1.set(RecommendDriver.R_KEY, rPath);
        conf1.set(RecommendDriver.BOOKS_SIMPLIFIED_KEY, booksSimplifiedPath);
        conf1.set(RecommendDriver.BOOK_TAGS_FLATTENED_KEY, bookTagsFlattened);

        Job job1 = Job.getInstance(conf1, "GenW1-ClusterScore");
        job1.setJarByClass(GenW1.class);
        FileInputFormat.addInputPath(job1, new Path(clusterPrefPath));
        FileOutputFormat.setOutputPath(job1, new Path(job1OutPath));
        job1.setMapperClass(ClusterScoreMapper.class);
        job1.setReducerClass(ClusterScoreReducer.class);
        job1.setOutputKeyClass(IntWritable.class);
        job1.setOutputValueClass(Text.class);
        job1.setNumReduceTasks(4);
        if (!job1.waitForCompletion(true))
            return false;

        // 第二阶段：生成推荐
        Configuration conf2 = new Configuration();
        conf2.set(RecommendDriver.R_KEY, rPath);
        conf2.set(RecommendDriver.CLUSTER_BOOK_SIM_KEY, job1OutPath);
        Job job2 = Job.getInstance(conf2, "GenW1-UserRec");
        job2.setJarByClass(GenW1.class);
        FileInputFormat.addInputPath(job2, new Path(userClusterPath));
        FileInputFormat.addInputPath(job2, new Path(rPath));
        FileOutputFormat.setOutputPath(job2, new Path(job2OutPath));
        job2.setMapperClass(UserRecMapper.class);
        job2.setReducerClass(UserRecReducer.class);
        job2.setOutputKeyClass(IntWritable.class);
        job2.setOutputValueClass(Text.class);
        job2.setNumReduceTasks(4);
        return job2.waitForCompletion(true);
    }
}
