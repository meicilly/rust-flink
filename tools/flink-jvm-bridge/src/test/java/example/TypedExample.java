package example;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SerializerConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.IOException;
import java.util.Base64;
import java.util.List;

/** Neither the record nor its keyed state value implements java.io.Serializable. */
public final class TypedExample {
    public static final class Reading {
        public String sensor;
        public int count;
        public Reading() {}
        public Reading(String sensor, int count) { this.sensor = sensor; this.count = count; }
    }

    public static final class Packed extends TypeSerializerSingleton<Reading> {
        @Override public boolean isImmutableType() { return false; }
        @Override public int getLength() { return -1; }
        @Override public Reading createInstance() { return new Reading(); }
        @Override public Reading copy(Reading v) { return new Reading(v.sensor, v.count); }
        @Override public Reading copy(Reading v, Reading reuse) { return copy(v); }
        @Override public void serialize(Reading v, DataOutputView out) throws IOException {
            out.writeInt(0xface1234);
            out.writeUTF(v.sensor);
            out.writeInt(v.count ^ 0x12345678);
        }
        @Override public Reading deserialize(DataInputView in) throws IOException {
            if (in.readInt() != 0xface1234) throw new IOException("bad packed header");
            return new Reading(in.readUTF(), in.readInt() ^ 0x12345678);
        }
        @Override public Reading deserialize(Reading reuse, DataInputView in) throws IOException {
            return deserialize(in);
        }
        @Override public void copy(DataInputView source, DataOutputView target) throws IOException {
            serialize(deserialize(source), target);
        }
        @Override public TypeSerializerSnapshot<Reading> snapshotConfiguration() { return new Snapshot(); }
        public static final class Snapshot extends SimpleTypeSerializerSnapshot<Reading> {
            public Snapshot() { super(Packed::new); }
        }
    }

    public static final class PackedInfo extends TypeInformation<Reading> {
        @Override public Class<Reading> getTypeClass() { return Reading.class; }
        @Override public TypeSerializer<Reading> createSerializer(SerializerConfig c) { return new Packed(); }
        @Override public boolean isBasicType() { return false; }
        @Override public boolean isTupleType() { return false; }
        @Override public int getArity() { return 1; }
        @Override public int getTotalFields() { return 1; }
        @Override public boolean isKeyType() { return false; }
        @Override public String toString() { return "packed reading"; }
        @Override public boolean equals(Object o) { return o instanceof PackedInfo; }
        @Override public boolean canEqual(Object o) { return o instanceof PackedInfo; }
        @Override public int hashCode() { return PackedInfo.class.hashCode(); }
    }

    public static final class Increment extends RichMapFunction<Reading, Reading> {
        private final boolean packed;
        private transient ValueState<Reading> previous;
        public Increment(boolean packed) { this.packed = packed; }
        @Override public void open(OpenContext ctx) {
            previous = getRuntimeContext().getState(packed
                    ? new ValueStateDescriptor<>("reading", new Packed())
                    : new ValueStateDescriptor<>("reading", Reading.class));
        }
        @Override public Reading map(Reading v) throws Exception {
            Reading last = previous.value();
            Reading result = new Reading(v.sensor + "!", v.count + (last == null ? 1 : last.count));
            previous.update(result);
            return result;
        }
    }

    static void addTo(StreamExecutionEnvironment env) {
        for (TypeInformation<Reading> info : types()) {
            boolean packed = info instanceof PackedInfo;
            env.fromData(info, new Reading("x", 4)).keyBy(r -> r.sensor)
                    .map(new Increment(packed)).returns(info).name(packed ? "packed" : "pojo").print();
        }
    }

    private static List<TypeInformation<Reading>> types() {
        return List.of(TypeInformation.of(Reading.class), new PackedInfo());
    }

    // Independent wire fixtures generated with the real job types, outside the worker.
    public static void main(String[] args) throws Exception {
        for (var type : types()) {
            var serializer = type.createSerializer(new ExecutionConfig().getSerializerConfig());
            for (var r : List.of(new Reading("测量", 4), new Reading("测量!", 5), new Reading("测量!", 9))) {
                var out = new DataOutputSerializer(64);
                serializer.serialize(r, out);
                System.out.println(Base64.getEncoder().encodeToString(out.getCopyOfBuffer()));
            }
        }
    }
}
