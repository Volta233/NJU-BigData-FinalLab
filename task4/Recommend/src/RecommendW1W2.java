import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;
import java.util.*;

public class RecommendW1W2 {

    // Mapper：合并W1和W2的输入数据
    public static class MergeMapper extends Mapper<Object, Text, IntWritable, Text> {
        private String fileTag;

        @Override
        protected void setup(Context context) throws IOException {
            // 通过输入路径判断数据来源
            String path = ((FileSplit) context.getInputSplit()).getPath().toString();
            if (path.contains("W1")) {
                fileTag = "W1:";
            } else if (path.contains("W2")) {
                fileTag = "W2:";
            } else {
                throw new IOException("Unknown input:"+path);
            }
        }

        @Override
        protected void map(Object key, Text value, Context context) 
                throws IOException, InterruptedException {
            String[] parts = value.toString().split("\t");
            if (parts.length == 2) {
                context.write(
                    new IntWritable(Integer.parseInt(parts[0])),
                    new Text(fileTag + parts[1])
                );
            }
        }
    }

    // Reducer：根据权重生成推荐列表
    public static class HybridReducer extends Reducer<IntWritable, Text, IntWritable, Text> {
        private static final List<Double> WEIGHTS = Arrays.asList(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9);
        private static final int MAX_RECS = 10;

        @Override
        protected void reduce(IntWritable key, Iterable<Text> values, Context context) 
                throws IOException, InterruptedException {
            
            // 加载用户推荐数据
            List<String> w1Books = new ArrayList<>();
            List<String> w2Books = new ArrayList<>();
            
            for (Text val : values) {
                String[] parts = val.toString().split(":");
                if (parts[0].equals("W1")) {
                    Collections.addAll(w1Books, parts[1].split(","));
                } else {
                    Collections.addAll(w2Books, parts[1].split(","));
                }
            }

            // 为每个权重生成推荐
            for (Double u : WEIGHTS) {
                List<String> recList = generateRecs(w1Books, w2Books, u);
                context.write(key, new Text(String.join(",", recList)));
            }
        }

        private List<String> generateRecs(List<String> w1, List<String> w2, double u) {
            List<String> result = new ArrayList<>(MAX_RECS);

            // 基础推荐数计算
            int w1Target = (int) Math.ceil(MAX_RECS * u);
            int w2Target = MAX_RECS - w1Target;

            // 阶段1：取基础推荐
            int w1Taken = Math.min(w1Target, w1.size());
            int w2Taken = Math.min(w2Target, w2.size());
            result.addAll(w1.subList(0, w1Taken));
            result.addAll(w2.subList(0, w2Taken));

            // 阶段2：动态补足逻辑
            int remaining = MAX_RECS - result.size();
            if (remaining > 0) {
                if (w1Taken < w1Target) {
                    // w1 中元素不够
                    int canTake = Math.min(remaining, w2.size() - w2Taken);
                    result.addAll(w2.subList(w2Taken, w2Taken + canTake));
                    remaining -= canTake;
                } else {
                    // w2 中元素不够
                    int canTake = Math.min(remaining, w1.size() - w1Taken);
                    result.addAll(w1.subList(w1Taken, w1Taken + canTake));
                    remaining -= canTake;
                }
            }
            return result;
        }
    }

    // 作业提交
    public static boolean run(String w1Path, String w2Path, String outputPath) 
            throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "HybridRecommend");
        
        // 设置多路径输入
        FileInputFormat.addInputPath(job, new Path(w1Path));
        FileInputFormat.addInputPath(job, new Path(w2Path));
        
        job.setJarByClass(RecommendW1W2.class);
        job.setMapperClass(MergeMapper.class);
        job.setReducerClass(HybridReducer.class);
        job.setOutputKeyClass(IntWritable.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(4);
        FileOutputFormat.setOutputPath(job, new Path(outputPath));
        
        return job.waitForCompletion(true);
    }
}