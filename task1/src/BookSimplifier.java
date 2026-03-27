package org.example;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class BookSimplifier {
    // Mapper类实现字段提取与decade转换
    public static class BookMapper
            extends Mapper<LongWritable, Text, IntWritable, Text> {

        // 自定义CSV解析方法
        private List<String> parseCSVLine(String line) {
            List<String> fields = new ArrayList<>();
            StringBuilder sb = new StringBuilder();
            boolean inQuotes = false;

            for (char c : line.toCharArray()) {
                if (c == '"') {
                    inQuotes = !inQuotes;
                } else if (c == ',' && !inQuotes) {
                    fields.add(sb.toString());
                    sb.setLength(0);
                } else {
                    sb.append(c);
                }
            }
            fields.add(sb.toString()); // 添加最后一个字段
            return fields;
        }

        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();
            if (line.startsWith("book_id")) return; // 跳过标题

            List<String> fields = parseCSVLine(line);

            // 提取目标字段
            String bookId = fields.get(0);
            if (bookId.equals("book_id")) return;

            String goodreadsId = fields.get(1);
            String bestBookId = fields.get(2);
            String workId = fields.get(3);
            String authors = fields.get(7);
            String pubYear = fields.get(8).split("\\.")[0];
            String title = fields.get(10);

            // 处理出版年代转换
            String decade;
            if (pubYear.isEmpty() || pubYear.equals("null")) {
                decade = "1900s";
            } else {
                try {
                    int year = Integer.parseInt(pubYear);
                    int decadeBase = (year / 10) * 10;
                    decade = decadeBase + "s";
                } catch (NumberFormatException e) {
                    decade = "1900s";
                }
            }

            // 构建新CSV行
            String simplifiedLine = String.join(",",
                    bookId, goodreadsId, bestBookId, workId,
                    authors, decade, title
            );

            context.write(new IntWritable(Integer.parseInt(bookId)), new Text(simplifiedLine));
        }
    }

    // Reducer类直接透传数据
    public static class BookReducer
            extends Reducer<IntWritable, Text, NullWritable, Text> {

        private boolean headerWritten = false;

        protected void reduce(IntWritable key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            // 写入标题行
            if (!headerWritten) {
                context.write(NullWritable.get(),
                        new Text("book_id,goodreads_book_id,best_book_id,work_id,authors,original_publication_decade,title"));
                headerWritten = true;
            }
            // 输出数据行
            for (Text val : values) {
                context.write(NullWritable.get(), val);
            }
        }
    }

    // 驱动类配置
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Book Data Simplifier");

        job.setJarByClass(BookSimplifier.class);
        job.setMapperClass(BookMapper.class);
        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(Text.class);

        job.setReducerClass(BookReducer.class);
        job.setNumReduceTasks(4);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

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
