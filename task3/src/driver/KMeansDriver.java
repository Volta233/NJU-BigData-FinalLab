package org.example;

import helper.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;

import java.util.*;
import java.io.*;

import static org.apache.hadoop.fs.MultipartUploaderFactory.LOG;

public class KMeansDriver {

    private static List<double[]> generateInitialCenters(Path inputPath, int k) throws IOException {
        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(conf);
        List<double[]> samples = new ArrayList<>();

        FileStatus[] fileStatuses = fs.listStatus(inputPath,
                path -> path.getName().startsWith("part-r-"));
        for (FileStatus status : fileStatuses) {
            try (SequenceFile.Reader reader = new SequenceFile.Reader(fs, status.getPath(), conf)) {
                Text key = new Text();
                VectorWritable value = new VectorWritable();
                while (reader.next(key, value)) {
                    samples.add(value.getVector().clone());
                }
            }
        }

        // 随机采样k个样本作为初始质心
        Collections.shuffle(samples);
        return samples.subList(0, Math.min(k, samples.size()));
    }

    private static Path getCurrentCentroidPath(Path baseOutputPath, int iteration) {
        return new Path(baseOutputPath, "centroids/iter_" + iteration);
    }

    // 将质心写入HDFS（使用SequenceFile格式）
    private static void writeCentersToHDFS(List<double[]> centers, Path outputPath) throws IOException {
        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(outputPath.toUri(), conf);

        // 强制创建目录（符合后续迭代的输出结构）
        fs.mkdirs(outputPath);

        try (SequenceFile.Writer writer = SequenceFile.createWriter(conf,
                SequenceFile.Writer.file(new Path(outputPath, "part-r-00000")),
                SequenceFile.Writer.keyClass(IntWritable.class),
                SequenceFile.Writer.valueClass(VectorWritable.class),
                SequenceFile.Writer.compression(SequenceFile.CompressionType.NONE)
        )) {
            for (int i=0; i<centers.size(); i++) {
                writer.append(new IntWritable(i), new VectorWritable(centers.get(i)));
            }
        }
    }

    private static List<double[]> loadCentroids(Configuration conf, Path centroidDir) throws IOException {
        List<double[]> centroids = new ArrayList<>();
        FileSystem fs = FileSystem.get(centroidDir.toUri(), conf);

        // 遍历目录下所有part文件
        for (FileStatus status : fs.listStatus(centroidDir,
                path -> path.getName().startsWith("part"))) {
            try (SequenceFile.Reader reader = new SequenceFile.Reader(fs, status.getPath(), conf)) {
                IntWritable key = new IntWritable();
                VectorWritable value = new VectorWritable();
                while (reader.next(key, value)) {
                    centroids.add(value.getVector().clone());
                }
            }
        }
        return centroids;
    }

    // 向量归一化（计算新质心）
    private static double[] normalizeVector(double[] sumVector, int totalCount) {
        double[] normalized = new double[sumVector.length];
        for (int i=0; i<sumVector.length; i++) {
            normalized[i] = sumVector[i] / totalCount;
        }
        return normalized;
    }

    // 向量加法（Reducer阶段累加使用）
    private static double[] addVectors(double[] vec1, double[] vec2) {
        double[] result = new double[vec1.length];
        for (int i=0; i<vec1.length; i++) {
            result[i] = vec1[i] + vec2[i];
        }
        return result;
    }

    // 收敛计数器枚举定义
    public enum ConvergenceCounter {
        CONVERGENCE_DELTA
    }

    public static class KMeansMapper extends Mapper<Text, VectorWritable, IntWritable, VectorSumWritable> {
        private List<double[]> centers = new ArrayList<>(); // 当前聚类中心集合
        private DistanceMeasure distanceMeasure = new EuclideanDistance();

        @Override
        protected void setup(Context context) throws IOException {
            Path centroidDir = new Path(context.getConfiguration().get("centroid.path"));
            // 使用统一加载方法
            this.centers = loadCentroids(context.getConfiguration(), centroidDir);
        }

        public void map(Text key, VectorWritable value, Context context)
                throws IOException, InterruptedException {
            double[] vector = value.getVector();
            int nearestCluster = findNearestCenter(vector); // 计算最近中心
            context.write(new IntWritable(nearestCluster),
                    new VectorSumWritable(vector, 1)); // 记录向量和与计数
        }

        private int findNearestCenter(double[] point) {
            double minDistance = Double.MAX_VALUE;
            int clusterIndex = 0;
            for (int i=0; i<centers.size(); i++) {
                double dist = distanceMeasure.compute(point, centers.get(i));
                if (dist < minDistance) {
                    minDistance = dist;
                    clusterIndex = i;
                }
            }
            return clusterIndex;
        }
    }

    public static class KMeansReducer extends Reducer<IntWritable, VectorSumWritable, IntWritable, VectorWritable> {
        private Map<Integer, double[]> newCenters = new HashMap<>();
        private Map<Integer, double[]> oldCenters = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException {
            // 加载旧质心到oldCenters
            Configuration conf = context.getConfiguration();
            Path oldCentroidPath = new Path(new Path(conf.get("centroid.path")), "part-r-00000");
            FileSystem fs = FileSystem.get(oldCentroidPath.toUri(), conf);
            try (SequenceFile.Reader reader = new SequenceFile.Reader(fs, oldCentroidPath, conf)) {
                IntWritable keyWritable = new IntWritable();
                VectorWritable valueWritable = new VectorWritable();
                while (reader.next(keyWritable, valueWritable)) {
                    int clusterId = keyWritable.get();
                    oldCenters.put(clusterId, valueWritable.getVector().clone());
                }
            }
            LOG.info("加载旧质心数量: " + oldCenters.size());
        }

        public void reduce(IntWritable key, Iterable<VectorSumWritable> values, Context context) {
            double[] sumVector = null;
            int totalCount = 0;
            for (VectorSumWritable val : values) {
                if (sumVector == null) {
                    sumVector = val.getVector().clone();
                } else {
                    sumVector = addVectors(sumVector, val.getVector());
                }
                totalCount += val.getCount();
            }

            // 计算新质心
            double[] newCenter;
            if (sumVector == null) {
                LOG.warn("Cluster-" + key.get() + " 无数据点，继承旧质心");
                // 从旧质心加载
                newCenter = oldCenters.get(key.get());
            } else {
                newCenter = normalizeVector(sumVector, totalCount);
            }
            newCenters.put(key.get(), newCenter);

        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            // 强制生成所有100个质心
            for (int clusterId = 0; clusterId < 100; clusterId++) {
                if (!newCenters.containsKey(clusterId)) {
                    LOG.warn("Cluster-" + clusterId + " 未分配数据点，继承旧质心");
                    newCenters.put(clusterId, oldCenters.get(clusterId).clone());
                }
                context.write(new IntWritable(clusterId),
                        new VectorWritable(newCenters.get(clusterId)));
            }

            // 计算收敛差异（原有逻辑）
            double totalDelta = 0.0;
            DistanceMeasure distance = new EuclideanDistance();
            for (Map.Entry<Integer, double[]> entry : newCenters.entrySet()) {
                int clusterId = entry.getKey();
                double[] newCenter = entry.getValue();
                double[] oldCenter = oldCenters.get(clusterId);
                totalDelta += distance.compute(oldCenter, newCenter);
            }
            context.getCounter(ConvergenceCounter.CONVERGENCE_DELTA).increment((long) (totalDelta * 1e6));
        }
    }

    public static class ClusterAssignMapper extends Mapper<Text, VectorWritable, Text, IntWritable> {
        private List<double[]> finalCenters = new ArrayList<>();
        private DistanceMeasure distanceMeasure = new EuclideanDistance();
        @Override
        protected void setup(Context context) throws IOException {
            // 加载最终收敛的质心
            Path finalCenterPath =  new Path(context.getConfiguration().get("final.centroid.path") + "/part-r-00000");
            try (SequenceFile.Reader reader = new SequenceFile.Reader(
                    FileSystem.get(context.getConfiguration()), finalCenterPath, context.getConfiguration())) {
                IntWritable key = new IntWritable();
                VectorWritable value = new VectorWritable();
                while (reader.next(key, value)) {
                    finalCenters.add(value.getVector());
                }
            }
        }

        public void map(Text userId, VectorWritable vector, Context context)
                throws IOException, InterruptedException {
            int nearestCluster = findNearestCluster(vector.getVector());
            context.write(userId, new IntWritable(nearestCluster));
        }

        private int findNearestCluster(double[] vector) {
            double minDistance = Double.MAX_VALUE;
            int clusterIndex = 0;
            for (int i=0; i<finalCenters.size(); i++) {
                double dist = distanceMeasure.compute(vector, finalCenters.get(i));
                if (dist < minDistance) {
                    minDistance = dist;
                    clusterIndex = i;
                }
            }
            return clusterIndex;
        }
    }

    public static class PassThroughReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

        private final IntWritable result = new IntWritable();

        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {

            // 遍历所有值并逐个输出
            for (IntWritable val : values) {
                result.set(val.get());
                context.write(key, result); // 输出格式：<Text, IntWritable>
            }
        }
    }

    private static void runClusterAssignmentJob(Path inputPath, Path outputPath, Path finalCentroidPath)
            throws Exception {
        Job job = Job.getInstance(new Configuration(), "Cluster Assignment");
        job.getConfiguration().set("final.centroid.path", finalCentroidPath.toString());
        job.setJarByClass(KMeansDriver.class);
        job.setMapperClass(ClusterAssignMapper.class);
        job.setReducerClass(PassThroughReducer.class);  // 新增Reducer
        job.setNumReduceTasks(4);

        FileInputFormat.addInputPath(job, inputPath);
        job.setInputFormatClass(SequenceFileInputFormat.class);
        FileOutputFormat.setOutputPath(job, new Path(outputPath, "clusters"));

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        job.waitForCompletion(true);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: KMeansDriver <input user_feature_vector> <output path>");
            System.exit(-1);
        }
        Configuration conf = new Configuration();
        Path inputPath = new Path(args[0]); // 特征向量输入路径
        Path outputPath = new Path(args[1]); // 最终输出路径
        FileSystem fs = FileSystem.get(conf);
        if (fs.exists(outputPath)) {
            fs.delete(outputPath, true); // 递归删除目录
        }
        int maxIterations = 10; // 最大迭代次数
        // 初始化质心（随机选取100个）
        List<double[]> initialCenters = generateInitialCenters(inputPath, 100);
        writeCentersToHDFS(initialCenters, getCurrentCentroidPath(outputPath, 0));

        int final_suffix = 0;
        // 迭代优化
        for (int i = 0; i<maxIterations; i++) {
            Job job = Job.getInstance(conf, "KMeans Iteration-"+i);

            Path inputCentroidPath = getCurrentCentroidPath(outputPath, i);
            Path outputCentroidPath = getCurrentCentroidPath(outputPath, i+1);

            job.getConfiguration().set("centroid.path", inputCentroidPath.toString());
            FileInputFormat.addInputPath(job, inputPath);
            FileOutputFormat.setOutputPath(job, outputCentroidPath);

            job.setJarByClass(KMeansDriver.class);
            job.setInputFormatClass(SequenceFileInputFormat.class);
            // 设置Mapper
            job.setMapperClass(KMeansMapper.class);
            job.setMapOutputKeyClass(IntWritable.class);
            job.setMapOutputValueClass(VectorSumWritable.class);

            // Reducer
            job.setReducerClass(KMeansReducer.class);
            job.setNumReduceTasks(1);
            job.setOutputKeyClass(IntWritable.class);
            job.setOutputValueClass(VectorWritable.class);
            job.setOutputFormatClass(SequenceFileOutputFormat.class);

            // 运行作业
            if (!job.waitForCompletion(true)) break;

            // 检查收敛性
            final_suffix++;
            long delta = job.getCounters().findCounter(ConvergenceCounter.CONVERGENCE_DELTA).getValue();
            if (delta < 1000) { // 0.0001 * 1e6 = 100
                final_suffix = i;
                break;
            }
        }

        Path finalCentroidPath = getCurrentCentroidPath(outputPath, final_suffix);
        // 最终分配阶段
        runClusterAssignmentJob(inputPath, outputPath, finalCentroidPath);
    }
}