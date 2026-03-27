package helper;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class VectorWritable implements Writable {
    private double[] vector;

    public VectorWritable() {}

    // 带参构造用于初始化数据
    public VectorWritable(double[] vector) {
        this.vector = vector;
    }

    public void write(DataOutput out) throws IOException {
        // 空值保护
        if (vector == null) {
            out.writeInt(0); // 写入0长度标识
            return;
        }
        out.writeInt(vector.length);
        for (double v : vector) out.writeDouble(v);
    }

    public void readFields(DataInput in) throws IOException {
        int len = in.readInt();
        vector = new double[len];
        for (int i=0; i<len; i++) vector[i] = in.readDouble();
    }

    public double[] getVector() {
        return vector;
    }
}