import java.io.IOException;
import java.util.Set;
import java.util.TreeSet;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class UserCountReducer extends Reducer<IntWritable, IntWritable, Text, IntWritable> {
    private Set<Integer> userIds = new TreeSet<>();
    public void reduce(IntWritable key, Iterable<IntWritable> values,
            Context context) throws IOException, InterruptedException {
        userIds.add(key.get());
    }
    @Override
    protected void cleanup(Context context)throws IOException, InterruptedException {
        context.write(new Text(""), new IntWritable(userIds.size()));
    }
}
