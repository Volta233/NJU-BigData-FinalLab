package org.example;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.Map;

public class YearIndexHandle {
    public static class YearIndexMapper extends Mapper<LongWritable, Text, Text, NullWritable> {
        private Set<String> decades = new HashSet<>();

        @Override
        public void map(LongWritable key, Text value, Context context) {
            String[] parts = value.toString().split(",(?=\\S|$)");
            if (parts.length >= 6) {
                String decade = parts[5].split(",")[0].trim();
                if (!decade.isEmpty() && !decade.equals("original_publication_decade")) {
                    decades.add(decade);
                }
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            for (String d : decades) {
                context.write(new Text(d), NullWritable.get());
            }
        }
    }

    public static class YearIndexReducer extends Reducer<Text, NullWritable, Text, IntWritable> {
        private Map<String, Integer> yearIndex = new TreeMap<>();
        private int index = 0;

        @Override
        public void reduce(Text key, Iterable<NullWritable> values, Context context) {
            yearIndex.put(key.toString(), index++);
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            for (Map.Entry<String, Integer> entry : yearIndex.entrySet()) {
                context.write(new Text(entry.getKey()), new IntWritable(entry.getValue()));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Get YearIndex");

        job.setJarByClass(YearIndexHandle.class);
        job.setMapperClass(YearIndexMapper.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(NullWritable.class);

        job.setReducerClass(YearIndexReducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        Path output_Path = new Path(args[1]);
        FileSystem fs = FileSystem.get(conf);
        if (fs.exists(output_Path)) {
            fs.delete(output_Path, true); // 递归删除目录
        }
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, output_Path);

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}