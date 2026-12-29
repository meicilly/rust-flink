package org.apache.flink.rustbridge;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Single-threaded, big-endian UDS transport. Each frame is i32 length (type + payload),
 * u8 type, payload. Counts and blob lengths are non-negative i32. blob = length + bytes.
 * State requests (0x05/07/08) may be nested in ANY operator call, including onTimer.
 *
 * <p>M17 additions for the Rust peer. INIT/ACK, checkpoint/restore and the M16 batch
 * layout are unchanged. A batch is count followed by count records, each containing
 * u8 has_key (0/1), optional key blob, value blob, i64 timestamp.
 * <ul>
 *   <li>0x10 ADVANCE_TIME: i64 current_watermark, i64 current_processing_time (ms).
 *       Both clocks are inclusive and monotonic. Before the first tick processing time
 *       uses the system clock. Only ticks drain timers. Ties fire event time first.</li>
 *   <li>0x11 PROCESS_BROADCAST_BATCH: same payload as 0x03, for input 2.</li>
 *   <li>0x03, 0x10 and 0x11 return exactly one 0x04 BATCH_RESULT (including empty)
 *       or, only if a side output was emitted, 0x12 TAGGED_BATCH_RESULT. Decode the
 *       same M16 batch first, then i32 tag_count and tag_count pairs of
 *       (i32 zero-based record index, UTF-8 tag id blob). Indices strictly increase.
 *       Unlisted records are main output. Batch order is collect/output call order.</li>
 * </ul>
 * Optional INIT fields use the extractor keys without "m16.". For each of input,
 * broadcast_input, key and output, *_serializer_b64 is a Java-serialized Flink
 * TypeSerializer, *_type_class is a Java class name, *_encoding selects text (M16),
 * json, java (ObjectStream) or flink (TypeSerializer bytes without extra framing).
 * SQL eval receives one UTF-8 scalar or a JSON argument array, not planner RowData.
 * Checkpoint state remains opaque. Restore it together with Rust's keyed state.
 */
final class WorkerProtocol {
    static final int INIT_OPERATOR = 0x01, INIT_ACK = 0x02;
    static final int PROCESS_BATCH = 0x03, BATCH_RESULT = 0x04;
    static final int STATE_GET = 0x05, STATE_VALUE = 0x06, STATE_PUT = 0x07;
    static final int STATE_CLEAR = 0x08, STATE_ACK = 0x09;
    static final int CHECKPOINT_BARRIER = 0x0A, CHECKPOINT_ACK = 0x0B;
    static final int RESTORE_CHECKPOINT = 0x0C, RESTORE_ACK = 0x0D;
    static final int SHUTDOWN = 0x0E, SHUTDOWN_ACK = 0x0F, ERROR = 0xFF;
    static final int ADVANCE_TIME = 0x10, PROCESS_BROADCAST_BATCH = 0x11, TAGGED_BATCH_RESULT = 0x12;
    static final byte[] EMPTY = new byte[0];

    record Frame(int type, byte[] payload) {}
    record Record(byte[] key, byte[] value, long timestamp) {}

    private final DataInputStream input;
    private final DataOutputStream output;

    WorkerProtocol(SocketChannel socket) {
        input = new DataInputStream(new BufferedInputStream(Channels.newInputStream(socket)));
        output = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(socket)));
    }

    Frame receive() throws IOException {
        int length = input.readInt();
        if (length < 1) {
            throw new IOException("Invalid frame length " + Integer.toUnsignedString(length));
        }
        int type = input.readUnsignedByte();
        byte[] payload = input.readNBytes(length - 1);
        if (payload.length != length - 1) {
            throw new EOFException("Truncated frame");
        }
        return new Frame(type, payload);
    }

    void send(int type, byte[] payload) throws IOException {
        output.writeInt(Math.addExact(1, payload.length));
        output.writeByte(type);
        output.write(payload);
        output.flush();
    }

    // There is only one outstanding request. Never read a reply from the outer dispatch loop.
    byte[] stateRequest(int type, byte[] name, byte[] key, byte[] value) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream request = new DataOutputStream(bytes);
        writeBytes(request, name);
        writeBytes(request, key);
        if (type == STATE_PUT) {
            writeBytes(request, value);
        }
        send(type, bytes.toByteArray());
        Frame reply = receive();
        int expected = type == STATE_GET ? STATE_VALUE : STATE_ACK;
        if (reply.type() != expected) {
            throw new IOException("Unexpected state reply 0x" + Integer.toHexString(reply.type()));
        }
        ByteBuffer data = ByteBuffer.wrap(reply.payload());
        byte[] result = type == STATE_GET && readFlag(data) ? readBytes(data) : null;
        requireEnd(data);
        return result;
    }

    static byte[] readBytes(ByteBuffer data) throws IOException {
        int length = data.getInt();
        if (length < 0 || length > data.remaining()) {
            throw new IOException("Invalid byte string length " + Integer.toUnsignedString(length));
        }
        byte[] bytes = new byte[length];
        data.get(bytes);
        return bytes;
    }

    private static boolean readFlag(ByteBuffer data) throws IOException {
        return switch (data.get()) {
            case 0 -> false;
            case 1 -> true;
            default -> throw new IOException("Expected a 0 or 1 flag");
        };
    }

    static void requireEnd(ByteBuffer data) throws IOException {
        if (data.hasRemaining()) {
            throw new IOException("Unexpected trailing bytes in payload");
        }
    }

    private static void writeBytes(DataOutputStream data, byte[] bytes) throws IOException {
        data.writeInt(bytes.length);
        data.write(bytes);
    }

    // Validate the entire batch before user code can mutate state or write to a sink.
    static List<Record> readBatch(ByteBuffer data) throws IOException {
        int count = data.getInt();
        if (count < 0 || count > data.remaining() / (1 + Integer.BYTES + Long.BYTES)) {
            throw new IOException("Invalid batch count " + Integer.toUnsignedString(count));
        }
        List<Record> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            byte[] key = readFlag(data) ? readBytes(data) : null;
            records.add(new Record(key, readBytes(data), data.getLong()));
        }
        requireEnd(data);
        return records;
    }

    /** Encode at collect time because a UDF may reuse its output buffer. */
    static final class BatchResult {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private final DataOutputStream data = new DataOutputStream(bytes);
        private final List<Tag> tags = new ArrayList<>();
        private int count;

        private record Tag(int index, String id) {}

        BatchResult() throws IOException {
            data.writeInt(0);
        }

        void add(byte[] key, byte[] value, long timestamp, String tag) {
            try {
                data.writeBoolean(key != null);
                if (key != null) {
                    writeBytes(data, key);
                }
                writeBytes(data, value);
                data.writeLong(timestamp);
                if (tag != null) {
                    tags.add(new Tag(count, tag));
                }
                count++;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        void sendTo(WorkerProtocol protocol) throws IOException {
            if (!tags.isEmpty()) {
                data.writeInt(tags.size());
                for (Tag tag : tags) {
                    data.writeInt(tag.index());
                    writeBytes(data, tag.id().getBytes(UTF_8));
                }
            }
            byte[] payload = bytes.toByteArray();
            ByteBuffer.wrap(payload).putInt(count);
            protocol.send(tags.isEmpty() ? BATCH_RESULT : TAGGED_BATCH_RESULT, payload);
        }
    }
}
