import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.BufferedReader;

import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class GenR {

    public static class GenRMapper
            extends Mapper<Object, Text, IntWritable, IntWritable> {

        private IntWritable userId = new IntWritable();
        private IntWritable bookId = new IntWritable();

        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            String[] fields = line.split(",");

            // 跳过标题行
            if (fields.length > 0 && (fields[0].equals("user_id"))) {
                return;
            }

            if (fields.length == 3) { // rating.csv
                int user = Integer.parseInt(fields[0]); // 直接解析为int
                int book = Integer.parseInt(fields[1]);
                userId.set(user);
                bookId.set(book);
                context.write(userId, bookId);
            } else if (fields.length == 2) { // to_read.csv
                int user = Integer.parseInt(fields[0]);
                int book = Integer.parseInt(fields[1]);
                userId.set(user);
                bookId.set(book);
                context.write(userId, bookId);
            }
        }
    }

    public static class GenRReducer
            extends Reducer<IntWritable, IntWritable, IntWritable, Text> { // 输出值类型为Text

        private Text result = new Text();

        @Override
        protected void reduce(IntWritable key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {

            Set<Integer> bookSet = new HashSet<>(); // 使用Integer存储

            for (IntWritable val : values) {
                bookSet.add(val.get()); // 直接获取int值
            }

            List<Integer> bookList = new ArrayList<>(bookSet);
            Collections.sort(bookList); // 数字排序更高效

            // 构建逗号分隔字符串
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < bookList.size(); i++) {
                if (i > 0)
                    sb.append(",");
                sb.append(bookList.get(i));
            }

            result.set(sb.toString());
            context.write(key, result);
        }
    }

    public static boolean run(String rating_csv_path, String to_read_csv_path, String rPath)
            throws IOException, ClassNotFoundException, InterruptedException {

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "User Books");
        job.setJarByClass(GenR.class);
        job.setMapperClass(GenR.GenRMapper.class);
        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(IntWritable.class);

        // 设置Reducer输出类型
        job.setReducerClass(GenR.GenRReducer.class);
        job.setOutputKeyClass(IntWritable.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(4);
        FileInputFormat.addInputPath(job, new Path(rating_csv_path));
        FileInputFormat.addInputPath(job, new Path(to_read_csv_path));
        FileOutputFormat.setOutputPath(job, new Path(rPath));
        return job.waitForCompletion(true);
    }
}
