package org.example;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class BookTagFlattener {

    public static class BooksMapper extends Mapper<Object, Text, Text, Text> {
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String[] fields = value.toString().split(",");
            if (fields.length >= 3 && !fields[0].equals("book_id")) {
                String bookId = fields[0].trim();
                String goodreadsId = fields[1].trim();
                context.write(new Text(goodreadsId), new Text("B" + bookId));
            }
        }
    }

    public static class TagsMapper extends Mapper<Object, Text, Text, Text> {
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String[] fields = value.toString().split(",");
            if (fields.length == 3 && !fields[0].equals("goodreads_book_id")) {
                String goodreadsId = fields[0].trim();
                String tagId = fields[1].trim();
                String count = fields[2].trim();
                context.write(
                        new Text(goodreadsId),
                        new Text("T" + tagId + ":" + count)
                );
            }
        }
    }

    public static class JoinReducer extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            String bookId = null;
            Map<String, Integer> tagCounts = new HashMap<>();

            // 分离书籍ID和标签信息
            for (Text val : values) {
                String data = val.toString();
                if (data.startsWith("B")) { // 书籍ID
                    bookId = data.substring(1);
                } else if (data.startsWith("T")) { // 标签数据
                    String[] tagInfo = data.substring(1).split(":");
                    if (tagInfo.length == 2) {
                        tagCounts.put(tagInfo[0], Integer.parseInt(tagInfo[1]));
                    }
                }
            }

            // 生成最终输出格式
            if (bookId != null && !tagCounts.isEmpty()) {
                StringBuilder sb = new StringBuilder();
                for (Map.Entry<String, Integer> entry : tagCounts.entrySet()) {
                    if (sb.length() > 0) sb.append(",");
                    sb.append(entry.getKey()).append(":").append(entry.getValue());
                }
                context.write(new Text(bookId), new Text(sb.toString()));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Book Tag Flattener");
        job.setJarByClass(BookTagFlattener.class);

        // 设置多路径输入
        MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, BooksMapper.class);
        MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, TagsMapper.class);

        job.setReducerClass(JoinReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(4);

        Path outputPath = new Path(args[2]);
        FileSystem fs = FileSystem.get(conf);
        if (fs.exists(outputPath)) fs.delete(outputPath, true);

        FileOutputFormat.setOutputPath(job, outputPath);
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}