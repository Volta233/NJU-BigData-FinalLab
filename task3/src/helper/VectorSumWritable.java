package helper;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class VectorSumWritable implements Writable {
    private double[] vectorSum;
    private int count;

    public VectorSumWritable(double[] vector, int count) {
        this.vectorSum = vector;
        this.count = count;
    }

    public VectorSumWritable() {
        // 必须包含无参构造，用于Hadoop反射
        this.vectorSum = new double[0];
        this.count = 0;
    }

    public void write(DataOutput out) throws IOException {
        out.writeInt(vectorSum.length);
        for (double v : vectorSum) out.writeDouble(v);
        out.writeInt(count);
    }

    public void readFields(DataInput in) throws IOException {
        int len = in.readInt();
        vectorSum = new double[len];
        for (int i=0; i<len; i++) vectorSum[i] = in.readDouble();
        count = in.readInt();
    }

    public double[] getVector() { return vectorSum; }
    public int getCount() { return count; }
}