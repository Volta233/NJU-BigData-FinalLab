public class RecommendDriver {
    public static final String W1_KEY = "W1";
    public static final String W2_KEY = "W2";
    public static final String R_KEY = "R";
    public final static String BOOK_TAGS_FLATTENED_KEY = "book_tags_flattened";
    public final static String BOOKS_SIMPLIFIED_KEY = "books_simplified";
    public final static String CLUSTER_BOOK_SIM_KEY = "cluster_book";
    public final static String TOPN_KEY = "topN";

    public static void main(String[] args) throws Exception {

        /*
         * 0. books_simplified(dir)
         * 1. book_tags_flattened(dir)
         * 2. books_similarity (dir)
         * 3. ratings.csv
         * 4. to_read.csv
         * 5. user_cluster(dir)
         * 6. cluster_preference(dir)
         * 7. R (output)
         * 8. W1 (output)
         * 9. topNbook (output)
         * 10. W2 (output)
         * 11. Recommend (final output)
         */
        if (!GenR.run(args[3], args[4], args[7])) {
            System.exit(1);
        }

        if (!GenW1.run(args[0], args[1], args[5], args[6], args[7], args[8])) {
            System.exit(1);
        }
        if (!TopNBooks.run(args[2], args[9])) {
            System.exit(1);
        }
        if (!GenW2.run(args[9], args[7], args[10])) {
            System.exit(1);
        }

        if (!RecommendW1W2.run(args[8], args[10], args[11])) {
            System.exit(1);
        }
    }
}