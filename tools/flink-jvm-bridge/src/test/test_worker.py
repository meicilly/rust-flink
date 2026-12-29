"""Run with python3 src/test/test_worker.py after build.sh. Only the Python stdlib is needed."""

import base64
import json
import socket
import struct
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

BRIDGE = Path(__file__).resolve().parents[2]
JDK = BRIDGE.parent / "jdk/bin"
LIB = BRIDGE.parent / "flink-2.0.0/lib/*"
MAIN = "org.apache.flink.rustbridge.JvmOperatorWorkerMain"
EXTRACTOR = "org.apache.flink.rustbridge.JarGraphExtractorMain"
ADVANCE_TIME, PROCESS_BROADCAST_BATCH, TAGGED_BATCH_RESULT = 0x10, 0x11, 0x12


def blob(value):
    return struct.pack(">I", len(value)) + value


def batch(*records):
    data = bytearray(struct.pack(">I", len(records)))
    for key, value, ts in records:
        data += b"\0" if key is None else b"\1" + blob(key)
        data += blob(value) + struct.pack(">q", ts)
    return bytes(data)


def exact(conn, size):
    result = bytearray()
    while len(result) < size:
        part = conn.recv(size - len(result))
        if not part:
            raise EOFError("Worker disconnected")
        result.extend(part)
    return bytes(result)


def take_blob(payload):
    length, = struct.unpack_from(">I", payload)
    assert length <= len(payload) - 4
    return payload[4:4 + length], payload[4 + length:]


class Peer:
    def __init__(self, conn):
        self.conn = conn
        self.state = {}
        self.calls = []

    def send(self, kind, payload=b""):
        packet = blob(bytes([kind]) + payload)
        self.conn.sendall(packet[:2])
        self.conn.sendall(packet[2:])

    def receive(self, expected):
        while True:
            size, kind = struct.unpack(">IB", exact(self.conn, 5))
            assert size >= 1
            data = exact(self.conn, size - 1)
            if kind == expected:
                return data
            assert kind in (5, 7, 8), (kind, data)
            name, rest = take_blob(data)
            key, rest = take_blob(rest)
            address = (name.decode(), key)
            self.calls.append((kind, *address))
            if kind == 5:
                assert not rest
                value = self.state.get(address)
                self.send(6, b"\0" if value is None else b"\1" + blob(value))
            else:
                if kind == 7:
                    self.state[address], rest = take_blob(rest)
                else:
                    self.state.pop(address, None)
                assert not rest
                self.send(9)

    def result(self, outputs, tags=()):
        expected = batch(*outputs)
        if tags:
            expected += struct.pack(">I", len(tags))
            for index, tag in tags:
                expected += struct.pack(">I", index) + blob(tag.encode())
        actual = self.receive(TAGGED_BATCH_RESULT if tags else 4)
        assert actual == expected, (actual, expected)

    def process(self, inputs, outputs, tags=(), broadcast=False):
        self.send(PROCESS_BROADCAST_BATCH if broadcast else 3, batch(*inputs))
        self.result(outputs, tags)

    def advance(self, watermark, now, outputs=(), tags=()):
        self.send(ADVANCE_TIME, struct.pack(">qq", watermark, now))
        self.result(outputs, tags)

    def snapshot(self):
        self.send(10, struct.pack(">qq", 11, 20))
        reply = self.receive(11)
        state, rest = take_blob(reply[8:])
        assert reply[:8] == struct.pack(">q", 11) and state and not rest
        return reply

    def restore(self, checkpoint):
        self.send(12, checkpoint)
        assert self.receive(13) == checkpoint[:8]


@contextmanager
def worker(tmp, name, kind="udf", keyed=False, closure="", fatal=False, on_classpath=False,
           metadata=None, **options):
    jar = tmp / 'user "测试".jar'
    cp = f"{BRIDGE}/flink-jvm-bridge.jar:{LIB}"
    if on_classpath:
        cp += f":{jar}"
    marker = tmp / name
    path = tmp / "worker.sock"
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        server.bind(str(path))
        server.listen()
        server.settimeout(15)
        proc = subprocess.Popen([JDK / "java", f"-Dtest.marker={marker}", "-cp", cp, MAIN,
                                 "--socket", path], stderr=subprocess.PIPE)
        try:
            conn, _ = server.accept()
            with conn:
                conn.settimeout(15)
                peer = Peer(conn)
                config = dict(operator_class="WorkerTestFunctions$" + name, operator_kind=kind,
                              jar_path=None if on_classpath else str(jar), serialized_udf_b64=closure,
                              keyed=keyed, task_name='任务"一\n', subtask_index=1, parallelism=3)
                if metadata:
                    config.update({k.removeprefix("m16."): v for k, v in metadata.items()})
                    config["keyed"] = config["keyed"] == "true"
                config.update(options)
                peer.send(1, json.dumps(config).encode())
                ack = json.loads(peer.receive(2))
                assert ack["ok"] and isinstance(ack["has_state"], bool)
                if not closure:
                    assert ack["operator_class"] == config["operator_class"]
                if config["keyed"] or name == "Managed" or config["operator_kind"] in ("process", "broadcast_process"):
                    assert ack["has_state"]
                yield peer
                if not fatal:
                    peer.send(14)
                    assert peer.receive(15) == b""
            assert (proc.wait(timeout=8) != 0) == fatal
        finally:
            if proc.poll() is None:
                proc.kill()
            _, errors = proc.communicate()
            if errors and not (fatal and b"AssertionError: stop" in errors):
                print(errors.decode(errors="replace"))
            path.unlink()


def check(tmp):
    classes = tmp / "classes"
    classes.mkdir()
    tests = BRIDGE / "src/test/java"
    subprocess.run([JDK / "javac", "--release", "17", "-encoding", "UTF-8", "-cp", LIB, "-d", classes,
                    tests / "WorkerTestFunctions.java", tests / "example/AdvancedExample.java",
                    tests / "example/TypedExample.java"], check=True)
    jar = tmp / 'user "测试".jar'
    subprocess.run([JDK / "jar", "cfe", jar, "example.AdvancedExample", "-C", classes, "."], check=True)
    captured, binary_lambda = subprocess.check_output(
        [JDK / "java", "-cp", f"{classes}:{LIB}", "WorkerTestFunctions"], text=True).splitlines()

    with worker(tmp, "Split", "flat_map") as w:
        w.process([(b"", b"\xff\0", -5)], [(b"", b"\xff\0", -5), (b"", b"\7\0", -5)])
    assert (tmp / "Split").read_text() == "closed"
    with worker(tmp, "Keep", "filter", on_classpath=True) as w:
        w.process([(None, b"no", 1), (b"k", b"keep", 2)], [(b"k", b"keep", 2)])
    with worker(tmp, "Ignored", "map", closure=binary_lambda) as w:
        w.process([(None, b"\xff", 0)], [(None, b"\xff*", 0)])
    with worker(tmp, "Ignored", "map", closure=captured) as w:
        w.process([(None, b"a", 1)], [(None, "前缀a1/0".encode(), 1)])
        state = w.snapshot()
        w.process([(None, b"b", 2)], [(None, "前缀b2/1".encode(), 2)])
    with worker(tmp, "Ignored", "map", closure=captured) as w:
        w.restore(state)
        w.process([(None, b"c", 3)], [(None, "前缀c2/1".encode(), 3)])
    print("PASS  rich lifecycle, flat-map, filter, classpath, closures and local restore", flush=True)

    with worker(tmp, "Sum", "process", keyed=True) as w:
        a, b = b"\xff", b"\x02"
        w.process([(a, b"4", 1), (b, b"9", 2), (a, b"-1", 3), (a, b"clear", 4)],
                  [(a, b"-1/1/4", 1), (b, b"2/2/9", 2), (a, b"-1/3/3", 3)])
        assert w.state == {("总计", b): struct.pack(">q", 9)}
        assert [call[0] for call in w.calls] == [5, 7, 5, 7, 5, 7, 8]
    with worker(tmp, "TypedState", "process", keyed=True) as w:
        v = "你好".encode()
        w.process([(b"k", v, 42)], [(b"k", v, 42), (b"k", v + b"42", 42)])
        assert w.state["str", b"k"] == v
        assert w.state["int", b"k"] == struct.pack(">i", -7)
        assert w.state["raw", b"k"] == b"\0\xff"
        assert w.state["obj", b"k"].startswith(b"\xac\xed")
        assert w.calls[-3:] == [(7, "v2", b"k"), (5, "v2", b"k"), (8, "v2", b"k")]
    with worker(tmp, "Managed", "map") as w:
        w.process([(None, b"a", 0)], [(None, b"1", 0)])
        state = w.snapshot()
        w.process([(None, b"b", 0)], [(None, b"2", 0)])
        w.restore(state)
        w.process([(None, b"c", 0)], [(None, b"44", 0)])
    print("PASS  process contexts, keyed state wire formats and Flink operator state", flush=True)

    with worker(tmp, "Finite", "source") as w:
        w.process([], [(None, b"one", 0), (None, b"two", 23)])
        w.process([], [])
    with worker(tmp, "Supply", "source") as w:
        w.process([], [(None, b"supplied", 0)])
    with worker(tmp, "Sink", "sink") as w:
        w.process([(None, b"value", 16)], [])
    assert (tmp / "Sink").read_text() == "value16finished"
    with worker(tmp, "Apply") as w:
        w.process([(None, b"\xff\xfe", 0)], [(None, b"2", 0)])
    with worker(tmp, "Consume", "sink") as w:
        w.process([(None, b"consume", 0)], [])
    with worker(tmp, "Failing", fatal=True) as w:
        for payload in (batch() + b"x", b"\0\0\0\1\2" + bytes(12),
                        batch((None, b"fail", 1))):
            w.send(3, payload)
            err = json.loads(w.receive(255))
            assert err["recoverable"] and err["code"]
        assert 'bad "input"\n重试' in err["message"]
        w.process([(None, b"ok", 0)], [(None, b"ok", 0)])
        w.send(3, batch((None, b"fatal", 0)))
        assert not json.loads(w.receive(255))["recoverable"]
    print("PASS  sources, sinks, custom UDF, malformed frames and exception handling")
    check_advanced(tmp, jar)


def extract(jar, mode):
    cp = f"{BRIDGE}/flink-jvm-bridge.jar:{LIB}"
    raw = subprocess.check_output([JDK / "java", "-cp", cp, EXTRACTOR, "--jar", jar, "--arg", mode])
    return {v["name"]: v["metadata"] for v in json.loads(raw)["vertices"]
            if v["metadata"]["m16.execution_mode"] == "jvm_worker"}


def check_advanced(tmp, jar):
    graph = extract(jar, "streams")

    def operator(name, **options):
        return worker(tmp, name, metadata=graph[name], **options)

    with operator("timed") as w:
        w.advance(-3, 10)
        w.process([(b"b", b"7", 7), (b"a", b"2", 2), (b"a", b"4", 2)],
                  [(b"b", b"b/-3/10", 7), (b"b", b"7", 7),
                   (b"a", b"a/-3/10", 2), (b"a", b"2", 2),
                   (b"a", b"a/-3/10", 2), (b"a", b"4", 2)],
                  [(1, "提示"), (3, "提示"), (5, "提示")])
        w.advance(11, 14)  # Both explicitly deleted deadlines.
        snapshot, keyed = w.snapshot(), w.state.copy()

    # A new JVM with Rust's keyed values restored separately from the opaque checkpoint.
    with operator("timed") as w:
        w.state = keyed
        w.restore(snapshot)
        for payload in (struct.pack(">qq", 20, 20) + b"x", struct.pack(">qq", 10, 14)):
            w.send(ADVANCE_TIME, payload)
            assert json.loads(w.receive(255))["recoverable"]
        w.advance(12, 14, [(b"a", b"12", 12), (b"a", b"a/EVENT_TIME/4/3/12/14", 12)], [(0, "fired")])
        w.advance(12, 14)
        assert w.calls == [(5, "v", b"a"), (7, "v", b"a")]
        snapshot, keyed = w.snapshot(), w.state.copy()
    with operator("timed") as w:
        w.state = keyed
        w.restore(snapshot)
        # Same timestamp on distinct keys, both domains due, including a later event timer.
        w.advance(20, 15, [
            (b"a", b"15", 15), (b"a", b"a/PROCESSING_TIME/5/3/20/15", 15),
            (b"b", b"15", 15), (b"b", b"b/PROCESSING_TIME/7/3/20/15", 15),
            (b"b", b"17", 17), (b"b", b"b/EVENT_TIME/8/3/20/15", 17)],
            [(0, "fired"), (2, "fired"), (4, "fired")])
        assert w.state == {("v", b"a"): struct.pack(">i", 6), ("v", b"b"): struct.pack(">i", 9)}
        w.restore(w.snapshot())
        w.advance(100, 100)
    with operator("plain") as w:
        w.process([(None, b"test", 2)], [(None, b"test", 2)], [(0, "提示")])
        w.restore(w.snapshot())
        w.advance(5, 5, [(None, b"EVENT_TIME", 3), (None, b"PROCESSING_TIME", 3),
                         (None, b"EVENT_TIME", 4)], [(0, "提示"), (1, "提示"), (2, "提示")])
        w.advance(6, 6)
        w.send(PROCESS_BROADCAST_BATCH, batch())
        assert json.loads(w.receive(255))["recoverable"]
    print("PASS  timers, keyed callbacks, side tags, duplicate/delete/order and JVM restart", flush=True)

    with operator("rules") as w:
        w.process([(None, b"a", 1)], [(None, b"-/null", 1)])
        w.process([(None, b"7", 2)], [(None, b"updated/2", 2)], broadcast=True)
        snapshot = w.snapshot()
        w.process([(None, b"-1", 3)], [(None, b"updated/3", 3)], broadcast=True)
        w.process([(None, b"a", 4)], [(None, b"-/null", 4)])
    with operator("rules") as w:
        w.restore(snapshot)
        w.process([(None, b"a", 5), (None, b"b", 6)], [(None, b"7/kg", 5), (None, b"8/kg", 6)])
        assert not w.calls
    with operator("keyed rules") as w:
        w.process([(None, b"2", 1)], [], broadcast=True)
        w.process([(b"a", b"3", 5), (b"b", b"6", 5)], [(b"a", b"a/2", 5), (b"b", b"b/2", 5)])
        snapshot, keyed = w.snapshot(), w.state.copy()
    with operator("keyed rules") as w:
        w.state = keyed
        w.restore(snapshot)
        w.process([(None, b"7", 5)], [], broadcast=True)
        w.advance(6, 6, [(b"a", b"a/7/10", 6), (b"b", b"b/7/13", 6)])
    print("PASS  broadcast descriptors, read-only access, applyToKeyedState and restart", flush=True)

    fixtures = subprocess.check_output([JDK / "java", "-cp", f"{jar}:{LIB}", "example.TypedExample"])
    values = [base64.b64decode(line) for line in fixtures.splitlines()]
    assert len(values) == 6 and values[0] != values[3]
    for name, (raw, first, second) in (("pojo", values[:3]), ("packed", values[3:])):
        with operator(name) as w:
            w.send(3, batch((b"k", raw + b"x", 1)))
            assert json.loads(w.receive(255))["recoverable"] and not w.calls
            w.process([(b"k", raw, 2)], [(b"k", first, 2)])
            assert w.state["reading", b"k"] == first
            w.restore(w.snapshot())
            w.process([(b"k", raw, 3)], [(b"k", second, 3)])
            assert w.state["reading", b"k"] == second
    with operator("pojo", input_encoding="json", output_encoding="json") as w:
        w.send(3, batch((None, b'{"sensor":"x","count":4}', 8)))
        reply = w.receive(4)
        assert reply[:5] == struct.pack(">IB", 1, 0)
        value, rest = take_blob(reply[5:])
        assert json.loads(value) == {"sensor": "x!", "count": 5} and rest == struct.pack(">q", 8)
    with worker(tmp, "Failing", input_encoding="java", output_encoding="java") as w:
        string = bytes.fromhex("aced0005740005") + b"hello"
        w.process([(None, string, 4)], [(None, string, 4)])
    print("PASS  real PojoSerializer and custom serializer for UDS and state, JSON and Java", flush=True)

    scalar, = extract(jar, "sql").values()
    assert scalar["m16.udf_method"] == "eval"
    with worker(tmp, "scalar", metadata=scalar) as w:
        args = json.dumps(["你好", 2, 3, 1.5, True]).encode()
        w.process([(None, b"42", 1), (None, b"5000000000", 2), (None, b"abc", 3),
                   (None, b"4.5", 4), (None, b"false", 5), (b"k", args, 6), (None, b'["42"]', 7)],
                  [(None, b"int/42", 1), (None, b"long/5000000000", 2), (None, b"str/abc", 3),
                   (None, b"double/4.5", 4), (None, b"bool/false", 5),
                   (b"k", "你好/5/1.5/true".encode(), 6), (None, b"str/42", 7)])
        for invalid in (b"[1,2]", b"[1", b"[null]"):
            w.send(3, batch((None, invalid, 1)))
            assert json.loads(w.receive(255))["recoverable"]
        w.restore(w.snapshot())
        w.process([(None, args, 10)], [(None, "你好/5/1.5/true".encode(), 10)])
    print("PASS  SQL class registration, ScalarFunction lifecycle, eval types and overloads", flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=BRIDGE / "build") as tmp:
        check(Path(tmp))
