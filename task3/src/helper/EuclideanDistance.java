package helper;

public class EuclideanDistance implements DistanceMeasure {
    @Override
    public double compute(double[] vec1, double[] vec2) {
        double sum = 0.0;
        for (int i=0; i<vec1.length; i++) {
            sum += Math.pow(vec1[i] - vec2[i], 2);
        }
        return Math.sqrt(sum);
    }
}