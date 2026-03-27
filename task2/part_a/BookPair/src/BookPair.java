import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.KeyValueTextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class BookPair {

    public static class TokenizerMapper
            extends Mapper<Object, Text, IntWritable, IntWritable> {

        private static IntWritable bookId = new IntWritable();
        private static IntWritable userId = new IntWritable();

        public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            StringTokenizer itr = new StringTokenizer(value.toString(), ",");
            // 0: user_id 1: book_id 2: rating
            int idx = 0;
            while (itr.hasMoreTokens()) {
                String word = itr.nextToken();
                int number = 0;
                try {
                    number = Integer.parseInt(word);
                } catch (NumberFormatException e) {
                    // 转换失败，跳过本行
                    return;
                }
                if (idx == 0) {
                    userId.set(number);
                } else if (idx == 1) {
                    bookId.set(number);
                }
                ++idx;
            }
            context.write(userId, bookId);
        }
    }

    public static class BookPairReducer
            extends Reducer<IntWritable, IntWritable, Text, IntWritable> {
        private IntWritable count = new IntWritable();
        private Text outKey = new Text();
        private HashMap<Integer, HashMap<Integer, Integer>> pairCount = new HashMap<>();
        private int cnt = 0;
        private String getPairString(int bookId1, int bookId2) {
            return String.format("%d,%d", bookId1, bookId2);
        }

        private void writePairs(Context context) throws IOException, InterruptedException{
            for (Map.Entry<Integer, HashMap<Integer, Integer>> entry : pairCount.entrySet()) {
                HashMap<Integer, Integer> map = entry.getValue();
                for (Map.Entry<Integer, Integer> entry2: map.entrySet()) {
                    outKey.set(getPairString(entry.getKey(), entry2.getKey()));
                    count.set(entry2.getValue());
                    context.write(outKey, count);
                }
            }

        }

        public void reduce(IntWritable key, Iterable<IntWritable> values,
                Context context) throws IOException, InterruptedException {
            ArrayList<Integer> bookIds = new ArrayList<>();
            for (IntWritable val : values) {
                bookIds.add(val.get());
            }
            bookIds.sort(Comparator.naturalOrder());
            for (int i = 0; i < bookIds.size(); ++i) {
                for (int j = i + 1; j < bookIds.size(); ++j) {
                    int bookId1 = bookIds.get(i);
                    int bookId2 = bookIds.get(j);
                    if (bookId1 == bookId2)
                        continue;
                    HashMap<Integer, Integer> map = pairCount.get(bookId1);
                    if (map == null) {
                        map = new HashMap<>();
                    }
                    ++cnt;
                    map.put(bookId2, map.getOrDefault(bookId2, 0)+1);
                    pairCount.put(bookId1, map);
                    if (cnt > 1000000) {
                        cnt = 0;
                        writePairs(context);
                        pairCount.clear();
                    }
                }
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            writePairs(context);
            pairCount.clear();
            cnt = 0;
        }
    }

    public static class CountMapper
            extends Mapper<Text, Text, Text, IntWritable> {
        private IntWritable count = new IntWritable();

        public void map(Text key, Text value, Context context) throws IOException, InterruptedException {
            int cnt = Integer.parseInt(value.toString());
            count.set(cnt);
            context.write(key, count);
        }
    }

    public static class CountReducer
            extends Reducer<Text, IntWritable, Text, IntWritable> {
        private IntWritable result = new IntWritable();

        public void reduce(Text key, Iterable<IntWritable> values,
                Context context) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();

        // First Job: Generate book pairs
        Job job1 = Job.getInstance(conf, "book pairs generation");
        job1.setJarByClass(BookPair.class);
        job1.setMapperClass(TokenizerMapper.class);
        job1.setReducerClass(BookPairReducer.class);
        job1.setMapOutputKeyClass(IntWritable.class);
        job1.setMapOutputValueClass(IntWritable.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(IntWritable.class);
        job1.setNumReduceTasks(4);
        FileInputFormat.addInputPath(job1, new Path(args[0]));
        Path tempOut = new Path(args[1] + "_temp");
        FileOutputFormat.setOutputPath(job1, tempOut);
        boolean job1Success = job1.waitForCompletion(true);

        if (!job1Success) {
            System.exit(1);
        }

        // Second Job: Count pairs
        Job job2 = Job.getInstance(conf, "pair count");
        job2.setJarByClass(BookPair.class);
        job2.setInputFormatClass(KeyValueTextInputFormat.class);
        job2.setMapperClass(CountMapper.class);
        job2.setReducerClass(CountReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(IntWritable.class);
        job2.setNumReduceTasks(4);
        FileInputFormat.addInputPath(job2, tempOut);
        FileOutputFormat.setOutputPath(job2, new Path(args[1]));
        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}