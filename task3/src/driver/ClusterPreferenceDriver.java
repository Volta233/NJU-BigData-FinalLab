package org.example;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import java.util.*;
import java.io.*;
import java.util.stream.Collectors;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class ClusterPreferenceDriver {

    public static class EnhancedClusterMapper extends Mapper<LongWritable, Text, Text, Text> {
        private HashMap<String, String> userClusterMap = new HashMap<>();

        // 通过Configuration加载用户聚类文件
        @Override
        protected void setup(Context context)
                throws IOException, InterruptedException {
            Configuration conf = context.getConfiguration();
            FileSystem fs = FileSystem.get(conf);

            // 遍历user_cluster目录下所有part文件
            Path clusterDir = new Path(conf.get("user.cluster.path"));
            FileStatus[] partFiles = fs.listStatus(clusterDir,
                    path -> path.getName().startsWith("part-r-"));

            for (FileStatus status : partFiles) {
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(fs.open(status.getPath())))
                ) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        String[] parts = line.split("\t");
                        if (parts.length == 2) {
                            userClusterMap.put(parts[0], parts[1]);
                        }
                    }
                }
            }
        }

        // 解析用户偏好，按类簇分组输出
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String[] tokens = value.toString().split("\t");
            if (tokens.length != 2) return;

            String userId = tokens[0];
            String clusterId = userClusterMap.get(userId);
            if (clusterId == null) return; // 过滤无类簇用户

            // 分解标签、作者、年代数据
            String[] sections = tokens[1].split(";");
            for (String section : sections) {
                if (section.startsWith("tags=")) {
                    processSection(section.substring(5), "tag", clusterId, context);
                } else if (section.startsWith("authors=")) {
                    processSection(section.substring(8), "author", clusterId, context);
                } else if (section.startsWith("years=")) {
                    processSection(section.substring(6), "year", clusterId, context);
                }
            }
        }

        // 统一处理各分类数据项
        private void processSection(String data, String type, String clusterId, Context context)
                throws IOException, InterruptedException {
            String[] items = data.split("\\|");
            for (String item : items) {
                String[] kv = item.split(":");
                if (kv.length == 2) {
                    // 输出格式：类型:条目:频次（例如 tag:19983:108）
                    context.write(new Text(clusterId),
                            new Text(type + ":" + kv[0] + ":" + kv[1]));
                }
            }
        }
    }

    public static class EnhancedClusterReducer extends Reducer<Text, Text, Text, Text> {
        // 分类统计频次
        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            HashMap<String, Integer> tagMap = new HashMap<>();
            HashMap<String, Integer> authorMap = new HashMap<>();
            HashMap<String, Integer> yearMap = new HashMap<>();

            // 聚合同类簇数据
            for (Text val : values) {
                String[] parts = val.toString().split(":");
                String type = parts[0];
                String item = parts[1];
                int count = Integer.parseInt(parts[2]);

                switch (type) {
                    case "tag":
                        tagMap.put(item, tagMap.getOrDefault(item, 0) + count);
                        break;
                    case "author":
                        authorMap.put(item, authorMap.getOrDefault(item, 0) + count);
                        break;
                    case "year":
                        yearMap.put(item, yearMap.getOrDefault(item, 0) + count);
                        break;
                }
            }

            // 生成格式化输出
            String tags = getTopEntries(tagMap, 64);
            String authors = getTopEntries(authorMap, 32);
            String years = getTopEntries(yearMap, 8);

            context.write(key, new Text(String.format("tags=%s;authors=%s;years=%s",
                    tags, authors, years)));
        }

        // 获取排序后的TOP N条目
        private String getTopEntries(HashMap<String, Integer> map, int limit) {
            return map.entrySet().stream()
                    .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                    .limit(limit)
                    .map(e -> e.getKey() + ":" + e.getValue())
                    .collect(Collectors.joining("|"));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: KMeansDriver <input user_preference> <input user_cluster> <output path>");
            System.exit(-1);
        }
        Configuration conf = new Configuration();
        // 将用户聚类文件路径存入配置
        conf.set("user.cluster.path", args[1]);

        Job job = Job.getInstance(conf, "Cluster Preference");
        job.setJarByClass(ClusterPreferenceDriver.class);

        // 设置输入输出路径
        FileInputFormat.addInputPath(job, new Path(args[0]));

        Path outputPath = new Path(args[2]); // 最终输出路径
        FileSystem fs = FileSystem.get(conf);
        if (fs.exists(outputPath)) {
            fs.delete(outputPath, true); // 递归删除目录
        }
        FileOutputFormat.setOutputPath(job, outputPath);

        job.setMapperClass(EnhancedClusterMapper.class);
        job.setReducerClass(EnhancedClusterReducer.class);
        job.setNumReduceTasks(4);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}