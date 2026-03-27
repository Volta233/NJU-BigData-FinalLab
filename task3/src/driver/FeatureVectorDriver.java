package org.example;

import org.apache.commons.lang3.ArrayUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;

import java.io.*;
import java.util.*;
import helper.VectorWritable;

public class FeatureVectorDriver {

    public static class FeatureVectorMapper extends Mapper<LongWritable, Text, Text, VectorWritable> {
        private Map<String, String> tagIdToName = new HashMap<>();
        private Map<String, Integer> yearIndex = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException {
            Configuration conf = context.getConfiguration();

            // 加载tags.csv
            Path tagsPath = new Path(conf.get("tags.path"));
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(FileSystem.get(conf).open(tagsPath)))
            ) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split(",", 2);
                    tagIdToName.put(parts[0].trim(), parts[1].trim());
                }
            }

            // 加载年份索引
            Path yearPath = new Path(conf.get("year.index.path"));
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(FileSystem.get(conf).open(yearPath)))
            ) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split("\t");
                    yearIndex.put(parts[0], Integer.parseInt(parts[1]));
                }
            }
        }

        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] userData = value.toString().split("\t");
            String userId = userData[0];
            String[] features = userData[1].split(";");

            // 处理tags（512维）
            double[] tagVec = new double[512];
            String[] tags = features[0].substring(5).split("\\|");
            for (String tag : tags) {
                String[] t = tag.split(":");
                String tagName = tagIdToName.get(t[0]);
                int index = Math.abs(tagName.hashCode()) % 512;
                tagVec[index] += Double.parseDouble(t[1]);
            }

            // 处理authors（256维）
            double[] authorVec = new double[256];
            String[] authors = features[1].substring(8).split("\\|");
            for (String author : authors) {
                String[] a = author.split(":");
                int index = Math.abs(a[0].hashCode()) % 256;
                authorVec[index] += Double.parseDouble(a[1]);
            }

            // 处理years（动态维度）
            double[] yearVec = new double[yearIndex.size()];
            String[] years = features[2].substring(6).split("\\|");
            for (String year : years) {
                String y = year.split(":")[0];
                yearVec[yearIndex.get(y)] = 1.0; // One-Hot编码
            }

            // 拼接向量并归一化
            double[] combined = ArrayUtils.addAll(ArrayUtils.addAll(tagVec, authorVec), yearVec);
            double norm = Math.sqrt(Arrays.stream(combined).map(v -> v*v).sum());
            if (norm > 0) {
                for (int i=0; i<combined.length; i++) combined[i] /= norm;
            }

            context.write(new Text(userId), new VectorWritable(combined));
        }


    }

    public static class FeatureVectorReducer extends Reducer<Text, VectorWritable, Text, VectorWritable> {
        @Override
        public void reduce(Text key, Iterable<VectorWritable> values, Context context)
                throws IOException, InterruptedException {
            // 直接输出
            for (VectorWritable v : values) {
                context.write(key, v);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.set("tags.path", args[1]);
        conf.set("year.index.path", args[2] + "/part-r-00000");

        Job job = Job.getInstance(conf, "User Feature Vector");
        job.setJarByClass(FeatureVectorDriver.class);

        // 输入输出设置
        Path output_Path = new Path(args[3]);
        FileSystem fs = FileSystem.get(conf);
        if (fs.exists(output_Path)) {
            fs.delete(output_Path, true); // 递归删除目录
        }

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, output_Path);

        // Mapper设置
        job.setMapperClass(FeatureVectorMapper.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(VectorWritable.class);

        // Reducer设置
        job.setReducerClass(FeatureVectorReducer.class);
        job.setNumReduceTasks(4);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(VectorWritable.class);
        job.setOutputFormatClass(SequenceFileOutputFormat.class);

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}