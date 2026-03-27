package org.example;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;

import java.io.*;
import java.util.*;

public class UserPreferenceAnalysis {

    // Mapper类：处理用户行为数据，输出带权重的统计项
    public static class PreferenceMapper extends Mapper<LongWritable, Text, Text, Text> {
        // 预加载书籍元数据和标签数据
        private Map<String, List<String>> workIdToBookIds = new HashMap<>(); // work_id → [book_id1, book_id2...]
        private Map<String, List<String>> bookAuthors = new HashMap<>();  // book_id -> 作者列表
        private Map<String, String> bookDecades = new HashMap<>();        // book_id -> 出版年代
        private Map<String, Map<String, Integer>> bookTags = new HashMap<>(); // book_id -> 标签次数映射

        @Override
        protected void setup(Context context) throws IOException {
            // 加载books_simplified
            loadBooksSimplified(context);
            // 加载book_tags_flattened
            loadBookTags(context);
        }

        private List<String> parseAuthors(String authorsStr) {
            List<String> authors = new ArrayList<>();
            String[] splitAuthors = authorsStr.split(",");
            for (String author : splitAuthors) {
                authors.add(author.trim());
            }
            return authors;
        }

        private void loadBooksSimplified(Context context) throws IOException {
            Configuration conf = context.getConfiguration();
            String booksPath = conf.get("books.path");
            FileSystem fs = FileSystem.get(conf);
            Path dirPath = new Path(booksPath);

            // 遍历目录下所有文件，过滤出 part-* 文件
            FileStatus[] fileStatuses = fs.listStatus(dirPath, path -> {
                String name = path.getName();
                return name.startsWith("part-") && !name.contains("_SUCCESS");
            });

            for (FileStatus status : fileStatuses) {
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(fs.open(status.getPath())))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        String[] parts = line.split(",(?=\\S|$)");
                        String bookId = parts[0].trim();
                        if (bookId.equals("book_id")) continue;
                        String workId = parts[3].trim();
                        workIdToBookIds.computeIfAbsent(workId, k -> new ArrayList<>()).add(bookId);
                        bookAuthors.put(bookId, parseAuthors(parts[4].trim()));
                        bookDecades.put(bookId, parts[5].split(",")[0].trim());
                    }
                }
            }
        }

        private void loadBookTags(Context context) throws IOException {
            Configuration conf = context.getConfiguration();
            String tagsPath = conf.get("tags.path");
            FileSystem fs = FileSystem.get(conf);
            Path dirPath = new Path(tagsPath);

            FileStatus[] fileStatuses = fs.listStatus(dirPath, path -> {
                String name = path.getName();
                return name.startsWith("part-") && !name.contains("_SUCCESS");
            });

            for (FileStatus status : fileStatuses) {
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(fs.open(status.getPath())))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        String[] parts = line.split("\t");
                        String bookId = parts[0].trim();
                        if (bookId.equals("book_id")) continue;
                        Map<String, Integer> tags = new HashMap<>();
                        for (String tagEntry : parts[1].split(",")) {
                            String[] kv = tagEntry.split(":");
                            tags.put(kv[0].trim(), Integer.parseInt(kv[1].trim()));
                        }
                        bookTags.put(bookId, tags);
                    }
                }
            }
        }

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            // 输入格式：user_id, book_id(work_id)
            String[] fields = value.toString().split(",");
            String userId = fields[0].trim();
            String workId = fields[1].trim();

            // 获取该work_id对应的所有book_id
            List<String> bookIds = workIdToBookIds.get(workId);
            if (bookIds == null) return;

            // 遍历所有关联的book_id
            for (String bookId : bookIds) {
                // 输出标签
                Map<String, Integer> tags = bookTags.getOrDefault(bookId, new HashMap<>());
                for (Map.Entry<String, Integer> entry : tags.entrySet()) {
                    context.write(new Text(userId),
                            new Text(String.format("tag:%s:%d", entry.getKey(), entry.getValue())));
                }

                // 输出作者
                List<String> authors = bookAuthors.get(bookId);
                for (String author : authors) {
                    context.write(new Text(userId),
                            new Text(String.format("author:%s:1", author)));
                }

                // 输出年代
                String decade = bookDecades.get(bookId);
                context.write(new Text(userId),
                        new Text(String.format("year:%s:1", decade)));
            }
        }
    }

        // Reducer类：聚合统计结果
        public static class PreferenceReducer extends Reducer<Text, Text, Text, Text> {
            @Override
            public void reduce(Text key, Iterable<Text> values, Context context)
                    throws IOException, InterruptedException {
                Map<String, Integer> tags = new HashMap<>();
                Map<String, Integer> authors = new HashMap<>();
                Map<String, Integer> years = new HashMap<>();

                // 聚合所有统计项
                for (Text val : values) {
                    String[] parts = val.toString().split(":");
                    String type = parts[0];
                    String id = parts[1];
                    int count = Integer.parseInt(parts[2]);

                    switch (type) {
                        case "tag":
                            tags.put(id, tags.getOrDefault(id, 0) + count);
                            break;
                        case "author":
                            authors.put(id, authors.getOrDefault(id, 0) + count);
                            break;
                        case "year":
                            years.put(id, years.getOrDefault(id, 0) + count);
                            break;
                    }
                }

                // 格式化输出字符串
                String output = formatOutput(tags, authors, years);
                context.write(key, new Text(output));
            }

            private String formatOutput(Map<String, Integer> tags,
                                        Map<String, Integer> authors,
                                        Map<String, Integer> years) {
                StringBuilder sb = new StringBuilder();
                // 标签部分
                sb.append("tags=");
                appendMap(tags, sb);
                sb.append(";authors=");
                appendMap(authors, sb);
                sb.append(";years=");
                appendMap(years, sb);
                return sb.toString();
            }

            private void appendMap(Map<String, Integer> map, StringBuilder sb) {
                boolean first = true;
                for (Map.Entry<String, Integer> entry : map.entrySet()) {
                    if (!first) sb.append("|");
                    sb.append(entry.getKey()).append(":").append(entry.getValue());
                    first = false;
                }
            }
        }

        // 驱动函数
        public static void main(String[] args) throws Exception {
            Configuration conf = new Configuration();
            // 参数校验
            if (args.length < 5) {
                System.err.println("Usage: UserPreferenceAnalysis <ratings_path> <to_read_path> <books_path> <tags_path> <output_path>");
                System.exit(1);
            }

            // 将书籍和标签路径存入配置
            conf.set("books.path", args[2]);       // books_simplified路径
            conf.set("tags.path", args[3]);       // book_tags_flattened路径

            Job job = Job.getInstance(conf, "User Preference Analysis");
            // 设置Jar包和类映射
            job.setJarByClass(UserPreferenceAnalysis.class);
            job.setMapperClass(PreferenceMapper.class);
            job.setReducerClass(PreferenceReducer.class);

            // 设置输入输出格式
            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(Text.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(Text.class);
            job.setNumReduceTasks(4);
            // 设置多输入路径
            MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, PreferenceMapper.class); // ratings.csv
            MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, PreferenceMapper.class); // to_read.csv

            Path output_Path = new Path(args[4]);
            FileSystem fs = FileSystem.get(conf);
            if (fs.exists(output_Path)) {
                fs.delete(output_Path, true); // 递归删除目录
            }

            FileOutputFormat.setOutputPath(job, output_Path);

            System.exit(job.waitForCompletion(true) ? 0 : 1);
        }
}