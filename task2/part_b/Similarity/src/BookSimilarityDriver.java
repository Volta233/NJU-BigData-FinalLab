import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class BookSimilarityDriver {
    final static String BOOK_TAGS_FLATTENED_KEY = "book_tags_flattened";
    final static String BOOKS_SIMPLIFIED_KEY = "books_simplified";
    final static String USER_COUNT_KEY = "user_count";
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        // 计算用户总数
        Job userCount = Job.getInstance(conf, "Similarity");
        userCount.setJarByClass(UserCountMapper.class);
        userCount.setMapperClass(UserCountMapper.class);
        userCount.setReducerClass(UserCountReducer.class);
        userCount.setMapOutputKeyClass(IntWritable.class);
        userCount.setMapOutputValueClass(IntWritable.class);
        userCount.setOutputKeyClass(Text.class);
        userCount.setOutputValueClass(IntWritable.class);
        userCount.setNumReduceTasks(1);

        conf.set(BOOKS_SIMPLIFIED_KEY, args[2]);
        conf.set(BOOK_TAGS_FLATTENED_KEY, args[4]);
        conf.set(USER_COUNT_KEY, args[1]+"_temp");
        Job job = Job.getInstance(conf, "Book Similarity Calculator");
        FileInputFormat.addInputPath(userCount, new Path(args[3])); // ratings.csv
        Path tempOut = new Path(args[1]+"_temp");
        FileOutputFormat.setOutputPath(userCount, tempOut);
        userCount.waitForCompletion(true);


        // 设置Mapper
        job.setJarByClass(BookSimilarityMapper.class);
        job.setMapperClass(BookSimilarityMapper.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // 无Reducer，直接输出Mapper结果
        job.setNumReduceTasks(0);

        // 输入输出路径
        FileInputFormat.addInputPath(job, new Path(args[0])); // output of parta
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}