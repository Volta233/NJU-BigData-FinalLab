import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TopNBooks {
    public static class TopNBooksMapper extends Mapper<Object, Text, Text, Text> {

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] parts = value.toString().split("\\s+");
            if (parts.length == 2) {
                String[] books = parts[0].split(",");
                String book1 = books[0];
                String book2 = books[1];
                String similarity = parts[1];

                // Emit both directions to ensure we capture all relationships
                context.write(new Text(book1), new Text(book2 + "," + similarity));
                context.write(new Text(book2), new Text(book1 + "," + similarity));
            } else {
                throw new IOException("Books similarity format not right");
            }
        }
    }

    public static class TopNBooksReducer extends Reducer<Text, Text, Text, Text> {

        private static final int N = 10; // Top 10 similar books

        @Override
        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            List<BookSimilarity> similarities = new ArrayList<>();

            for (Text value : values) {
                String[] parts = value.toString().split(",");
                if (parts.length == 2) {
                    try {
                        String bookId = parts[0];
                        double similarity = Double.parseDouble(parts[1]);
                        similarities.add(new BookSimilarity(bookId, similarity));
                    } catch (NumberFormatException e) {
                        // Skip malformed entries
                    }
                }
            }

            // Sort by similarity in descending order
            Collections.sort(similarities, new Comparator<BookSimilarity>() {
                @Override
                public int compare(BookSimilarity o1, BookSimilarity o2) {
                    return Double.compare(o2.similarity, o1.similarity);
                }
            });

            // Prepare output string with top N
            StringBuilder output = new StringBuilder();
            int count = Math.min(N, similarities.size());

            for (int i = 0; i < count; i++) {
                BookSimilarity bs = similarities.get(i);
                output.append(bs.bookId).append("-").append(bs.similarity);
                if (i != count-1) {
                    output.append(",");
                }
            }

            context.write(key, new Text(output.toString()));
        }

        private static class BookSimilarity {
            String bookId;
            double similarity;

            BookSimilarity(String bookId, double similarity) {
                this.bookId = bookId;
                this.similarity = similarity;
            }
        }
    }

    public static boolean run(String booksSimilarityDir, String topNBooksDir)
            throws Exception {

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Top N Similar Books");

        job.setJarByClass(TopNBooks.class);
        job.setMapperClass(TopNBooksMapper.class);
        job.setReducerClass(TopNBooksReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(4);

        FileInputFormat.addInputPath(job, new Path(booksSimilarityDir));
        FileOutputFormat.setOutputPath(job, new Path(topNBooksDir));

        return job.waitForCompletion(true);
    }

}