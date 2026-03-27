import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.*;

/**
 * GenW2 - 基于图书相似度为用户生成推荐列表
 */
public class GenW2 {

    /**
     * Mapper类 - 处理图书相似度数据并为用户生成候选推荐
     */

    public static class GenW2Mapper extends Mapper<Object, Text, Text, Text> {

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] parts = value.toString().split("\\s+");
            if (parts.length >= 2) {
                String userId = parts[0];
                // Emit user with all their books
                context.write(new Text(userId), new Text(parts[1]));
            }
        }
    }

    public static class GenW2Reducer extends Reducer<Text, Text, Text, Text> {

        private Map<String, Map<String, Double>> bookSimilarities = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            // Load book similarities
            Configuration conf = context.getConfiguration();
            String topNDir = conf.get(RecommendDriver.TOPN_KEY);
            try {
                CacheHelper.loadFilesInDir(conf, topNDir, (line) -> {
                    String[] parts = line.split("\\s+"); // 按空白字符分割
                    if (parts.length < 2)
                        return; // 跳过无效行

                    String sourceBookId = parts[0];
                    Map<String, Double> similarities = new HashMap<>();

                    // 解析相似书籍列表
                    String[] similarBooks = parts[1].split(",");
                    for (String bookPair : similarBooks) {
                        String[] pair = bookPair.split("-");
                        if (pair.length == 2) {
                            try {
                                String targetBookId = pair[0];
                                double similarity = Double.parseDouble(pair[1]);
                                similarities.put(targetBookId, similarity);
                            } catch (NumberFormatException e) {
                                // 忽略格式错误的条目
                            }
                        }
                    }

                    // 存入主数据结构
                    bookSimilarities.put(sourceBookId, similarities);

                });
            } catch (IOException e) {
                e.printStackTrace();
                throw e;
            } catch (URISyntaxException e) {
                e.printStackTrace();
                throw new IOException("bad uri");
            }
        }

        @Override
        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            String userId = key.toString();
            Set<String> userBooks = new HashSet<>(); // 使用Set提高查找效率
            PriorityQueue<Map.Entry<String, Double>> candidateQueue = new PriorityQueue<>(Map.Entry.comparingByValue());

            // 1. 收集用户的所有书籍
            for (Text value : values) {
                Collections.addAll(userBooks, value.toString().split(","));
            }
            int maxCandidates = 10 + userBooks.size();

            // 2. 为每本用户书籍获取TopN相似书籍
            for (String bookId : userBooks) {
                Map<String, Double> similarities = bookSimilarities.get(bookId);
                if (similarities != null) {
                    // 使用优先队列获取当前书籍的TopN相似书籍

                    for (Map.Entry<String, Double> entry : similarities.entrySet()) {
                        String similarBook = entry.getKey();
                        if (!userBooks.contains(similarBook)) { // 排除用户已有的书籍
                            if (candidateQueue.size() < maxCandidates) {
                                candidateQueue.add(entry);

                            } else if (candidateQueue.peek().getValue() < entry.getValue()) {
                                candidateQueue.poll();
                                candidateQueue.add(entry);
                            }
                        }
                    }

                }
            }

            // 3. 输出结果
            List<String> recommendations = new ArrayList<>();

            while (!candidateQueue.isEmpty()) {
                recommendations.add(candidateQueue.poll().getKey());
            }

            context.write(new Text(userId), new Text(String.join(",", recommendations)));
        }
    }

    /**
     * 运行推荐生成作业
     * 
     * @param book_similarity_dir 图书相似度数据目录
     * @param r_dir               用户历史数据目录
     * @param output_dir          输出目录
     * @return 作业是否成功完成
     */
    public static boolean run(String topNDir, String rDir, String outputDir) throws Exception {
        Configuration conf = new Configuration();
        conf.set(RecommendDriver.TOPN_KEY, topNDir);
        Job job = Job.getInstance(conf, "GenW2");
        job.setJarByClass(GenW2.class);

        FileInputFormat.addInputPath(job, new Path(rDir));
        FileOutputFormat.setOutputPath(job, new Path(outputDir));

        job.setMapperClass(GenW2Mapper.class);
        job.setReducerClass(GenW2Reducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(4);

        return job.waitForCompletion(true);
    }
}
