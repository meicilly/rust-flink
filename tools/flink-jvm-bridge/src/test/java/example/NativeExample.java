package example;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class NativeExample {
    public static void main(String[] args) throws Exception {
        System.out.println("user output");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromData("one", "二", "quote\"\n").print("native");
        env.execute("原生 " + String.join("|", args));
    }
}
