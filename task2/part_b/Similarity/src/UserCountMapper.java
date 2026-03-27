import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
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
public class UserCountMapper extends Mapper<Object, Text, IntWritable, IntWritable> {
    private Set<Integer> userIds = new HashSet<>();
    private IntWritable one = new IntWritable(1);
    @Override
    public void map(Object key, Text value, Context context) 
            throws IOException, InterruptedException {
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
                    userIds.add(number);
                }
                ++idx;
            }
    }
    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        for (Integer u:userIds) {
            context.write(new IntWritable(u), one);
        }
    }
}