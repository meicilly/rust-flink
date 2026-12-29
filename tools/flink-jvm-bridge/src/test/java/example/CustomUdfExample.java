package example;

import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class CustomUdfExample {
    public static final class Add implements MapFunction<Integer, Integer> {
        private final int offset;

        public Add(int offset) {
            this.offset = offset;
        }

        @Override
        public Integer map(Integer n) {
            return n + offset;
        }
    }

    public static final class Above implements FilterFunction<Integer> {
        private final int threshold;

        public Above(int threshold) {
            this.threshold = threshold;
        }

        @Override
        public boolean filter(Integer n) {
            return n > threshold;
        }
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        int offset = args.length > 0 ? Integer.parseInt(args[0]) : 7;
        int threshold = args.length > 1 ? Integer.parseInt(args[1]) : 9;
        env.fromData(1, 2, 3)
                .map(new Add(offset)).name("Add offset").setMaxParallelism(64)
                .filter(new Above(threshold)).name("Check threshold")
                .print();
        env.execute("custom closures");
    }
}
