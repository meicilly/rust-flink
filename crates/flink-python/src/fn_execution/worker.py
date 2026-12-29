"""Embedded process worker. Only the dedicated pipe carries IPC frames."""

import hashlib
import importlib
import io
import json
import os
import pickle
import struct
import sys
import traceback
from decimal import Decimal, localcontext

# Keep print(), sys.__stdout__ and native writes to fd 1 out of the protocol.
wire = os.fdopen(os.dup(1), "wb")
os.dup2(2, 1)
source = sys.stdin.buffer
limit = int(sys.argv[1])
header = struct.Struct(">IBBI")
magic = 0xF1
types = ("Null", "Boolean", "TinyInt", "SmallInt", "Int", "BigInt",
         "Float", "Double", "VarChar", "VarBinary", "Timestamp")
formats = (None, ">?", ">b", ">h", ">i", ">q", ">f", ">d", None, None, ">q")


class Reader(io.BytesIO):
    def number(self, fmt):
        return struct.unpack(fmt, self.read(struct.calcsize(fmt)))[0]

    def blob(self):
        size = self.number(">I")
        value = self.read(size)
        if len(value) != size:
            raise ValueError("truncated byte string")
        return value

    def finish(self):
        if self.read(1):
            raise ValueError("trailing payload bytes")


def blob(value):
    return struct.pack(">I", len(value)) + value


def record_batch(payload):
    reader = Reader(payload)
    records = [reader.blob() for _ in range(reader.number(">I"))]
    reader.finish()
    return records


def convert(value, logical_type):
    if value is None:
        return None
    if isinstance(logical_type, dict):
        if "Decimal" in logical_type:
            spec = logical_type["Decimal"]
            with localcontext() as ctx:
                ctx.prec = spec["precision"]
                number = Decimal(value)
                scaled = number.quantize(Decimal(1).scaleb(-spec["scale"]))
                if not number.is_finite() or number != scaled:
                    raise ValueError(f"invalid {logical_type} value")
                return scaled
        logical_type = "Timestamp"
    if logical_type == "Boolean" and type(value) is bool:
        return value
    if logical_type in ("TinyInt", "SmallInt", "Int", "BigInt", "Timestamp") and type(value) is int:
        struct.pack(formats[types.index(logical_type)], value)  # range check
        return value
    if logical_type in ("Float", "Double") and type(value) in (int, float):
        fmt = formats[types.index(logical_type)]
        return struct.unpack(fmt, struct.pack(fmt, value))[0]
    if logical_type == "VarChar" and isinstance(value, str):
        return value
    if logical_type == "VarBinary" and isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    raise TypeError(f"expected {logical_type}, got {type(value).__name__}")


def read_field(reader):
    tag = reader.number(">B")
    if tag == 0:
        return None
    if tag == 8:
        return reader.blob().decode()
    if tag == 9:
        return reader.blob()
    if tag == 1:
        value = reader.number(">B")
        if value > 1:
            raise ValueError("invalid boolean")
        return bool(value)
    return reader.number(formats[tag])


def rows(payload, descriptor):
    reader = Reader(payload)
    schema = descriptor["input_types"]
    for _ in range(reader.number(">I")):
        kind = reader.number(">B")
        arity = reader.number(">I")
        if kind > 3 or arity != len(schema):
            raise ValueError(f"invalid RowKind {kind} or input arity {arity}, expected {len(schema)}")
        start = reader.tell()
        values = tuple(convert(read_field(reader), ty) for ty in schema)
        args = (values,) if descriptor["takes_row_as_input"] else values
        yield kind, args, payload[start:reader.tell()]
    reader.finish()


def field(value, logical_type):
    value = convert(value, logical_type)
    if value is None:
        return b"\x00"
    # RowData has no decimal variant. Carry its exact base-10 representation.
    if isinstance(value, Decimal):
        value, logical_type = format(value, "f"), "VarChar"
    tag = 10 if isinstance(logical_type, dict) else types.index(logical_type)
    if tag == 8:
        return b"\x08" + blob(value.encode())
    if tag == 9:
        return b"\x09" + blob(value)
    return bytes([tag]) + struct.pack(formats[tag], value)


def result_row(kind, values, schema, prefix=b"", prefix_size=0):
    if len(values) != len(schema):
        raise ValueError(f"expected {len(schema)} result columns, got {len(values)}")
    fields = b"".join(field(v, ty) for v, ty in zip(values, schema))
    return struct.pack(">IBI", 1, kind, prefix_size + len(schema)) + prefix + fields


def table_rows(result, width):
    if result is None:
        return
    # A bare multi-column tuple is one row. An iterable of tuples is many.
    if isinstance(result, tuple) and width > 1 and result and not isinstance(result[0], (tuple, list)):
        result = (result,)
    elif isinstance(result, (str, bytes, bytearray)) or not hasattr(result, "__iter__"):
        result = (result,)
    for item in result:
        yield item if isinstance(item, (list, tuple)) else (item,)


class FunctionContext:
    def __init__(self, parameters):
        self.parameters = parameters

    def get_job_parameter(self, key, default_value=None):
        return self.parameters.get(key, default_value)


class ProcessContext:
    def __init__(self, key):
        self.key = key

    def get_current_key(self):
        return self.key


class Operation:
    def __init__(self, descriptor):
        self.descriptor = descriptor
        self.kind = descriptor["kind"]
        self.name = descriptor["name"].encode()
        if descriptor["serialized_fn"]:
            function = pickle.loads(bytes(descriptor["serialized_fn"]))
        else:
            function = importlib.import_module(descriptor["module"])
            for part in descriptor["qualname"].split("."):
                function = getattr(function, part)
        self.function = function() if isinstance(function, type) else function
        params = descriptor["extra_args"]
        self.schema = [descriptor["output_type"]]
        self.join = False
        if self.kind == "AggregateFunction":
            self.aggregate = AggregateFunctionOperation(self.function, descriptor)
        elif self.kind in ("ScalarFunction", "TableFunction", "ProcessFunction"):
            method = params.get("flink.datastream.method", "eval")
            self.evaluate = getattr(self.function, method, getattr(self.function, "eval", self.function))
            if self.kind == "ProcessFunction":
                self.process = getattr(self.function, "process_element", None)
                self.keyed = params.get("flink.datastream.keyed") == "true"
                self.evaluate = self.process or self.evaluate
            if not callable(self.evaluate):
                raise TypeError("expected callable or eval method")
            self.arrow = ArrowOperation(descriptor, self.evaluate) if "flink.arrow.max_batch_size" in params else None
            if self.kind == "TableFunction":
                if "flink.table.output_types" in params:
                    self.schema = json.loads(params["flink.table.output_types"])
                self.join = params.get("flink.table.join_input") == "true"
        else:
            raise ValueError(f"unsupported Python function kind {self.kind}")
        if hasattr(self.function, "open"):
            self.function.open(FunctionContext(params))

    def process_element(self, payload):
        if self.kind == "AggregateFunction":
            yield from self.aggregate.process_element(payload)
            return
        if self.arrow is not None:
            yield self.arrow.process(payload)
            return
        for kind, args, raw in rows(payload, self.descriptor):
            if self.kind == "ProcessFunction":
                as_row = self.descriptor["takes_row_as_input"]
                values = args[0] if as_row else args
                key = None
                if self.keyed:
                    values, key = values[:-1], values[-1]
                if self.process is not None:
                    value = values if as_row or len(values) != 1 else values[0]
                    args = (value, ProcessContext(key))
                else:
                    args = (values,) if as_row else values
            result = self.evaluate(*args)
            if self.kind == "ScalarFunction":
                yield result_row(kind, (result,), self.schema)
            else:
                for values in table_rows(result, len(self.schema)):
                    if self.join:
                        yield result_row(kind, values, self.schema, raw, len(self.descriptor["input_types"]))
                    else:
                        yield result_row(kind, values, self.schema)

    def close(self):
        if hasattr(self.function, "close"):
            self.function.close()


# Checkpoints are data only. Tagged containers avoid collisions with user
# dictionary keys and preserve Python distinctions that JSON alone would lose.
def freeze(value):
    if isinstance(value, dict):
        return {"dict": [[freeze(k), freeze(v)] for k, v in value.items()]}
    if isinstance(value, tuple):
        return {"tuple": [freeze(v) for v in value]}
    if isinstance(value, list):
        return [freeze(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return {type(value).__name__: sorted(map(freeze, value), key=json.dumps)}
    if isinstance(value, bytearray):
        return {"bytearray": value.hex()}
    if isinstance(value, bytes):
        return {"bytes": value.hex()}
    if isinstance(value, Decimal):
        return {"decimal": str(value)}
    if isinstance(value, float):
        return {"float": value.hex()}
    return value


def thaw(value):
    if isinstance(value, list):
        return [thaw(v) for v in value]
    if isinstance(value, dict):
        (tag, data), = value.items()
        if tag == "dict":
            return {thaw(k): thaw(v) for k, v in data}
        if tag == "tuple":
            return tuple(thaw(v) for v in data)
        if tag in ("set", "frozenset"):
            return (set if tag == "set" else frozenset)(map(thaw, data))
        if tag == "bytearray":
            return bytearray.fromhex(data)
        if tag == "bytes":
            return bytes.fromhex(data)
        if tag == "decimal":
            return Decimal(data)
        if tag == "float":
            return float.fromhex(data)
        raise ValueError("unknown accumulator type")
    return value


class AggregateFunctionOperation:
    def __init__(self, function, descriptor):
        for method in ("create_accumulator", "accumulate", "get_value"):
            if not callable(getattr(function, method, None)):
                raise TypeError(f"missing aggregate method {method}")
        self.function = function
        self.descriptor = descriptor
        self.state = {}
        self.pending = bytearray()
        self.chunk_size = limit - header.size - 5 - len(descriptor["name"].encode())
        signature = dict(descriptor)
        del signature["name"]  # Partition-specific transform IDs may differ.
        self.signature = hashlib.sha256(json.dumps(signature, sort_keys=True).encode()).hexdigest()

    def snapshot(self, kind, data):
        payload = json.dumps([1, self.signature, kind, data], separators=(",", ":"), allow_nan=False).encode()
        for start in range(0, len(payload), self.chunk_size):
            yield payload[start:start + self.chunk_size]

    def load(self, kind, payload):
        version, signature, actual, data = json.loads(payload)
        if (version, signature, actual) != (1, self.signature, kind):
            raise ValueError("incompatible aggregate snapshot")
        return data

    def process_element(self, payload):
        op, key, *args = record_batch(payload)
        if op in (b"append", b"commit"):
            chunk, = args
            self.pending.extend(chunk)
            if op == b"append":
                return
            op, key, *args = record_batch(self.pending)
            self.pending.clear()
        elif self.pending:
            raise ValueError("interrupted aggregate request")
        if op == b"snapshot_state":
            items = [[k.hex(), freeze(v)] for k, v in sorted(self.state.items())]
            yield from self.snapshot("state", items)
            return
        if op == b"restore_state":
            snapshot, = args
            restored = {}
            for name, value in self.load("state", snapshot):
                target = bytes.fromhex(name)
                if target in restored:
                    raise ValueError("duplicate checkpoint key")
                restored[target] = thaw(value)
            self.state = restored
            return
        if op == b"restore_accumulator":
            snapshot, = args
            self.state[key] = thaw(self.load("accumulator", snapshot))
            return

        if key not in self.state:
            self.state[key] = self.function.create_accumulator()
        acc = self.state[key]
        if op == b"create_accumulator":
            return
        if op == b"process_rows":
            batch, = args
            for kind, values, _ in rows(batch, self.descriptor):
                method = self.function.retract if kind in (1, 3) else self.function.accumulate
                updated = method(acc, *values)
                if updated is not None:
                    acc = self.state[key] = updated
        elif op == b"get_value":
            yield result_row(0, (self.function.get_value(acc),), [self.descriptor["output_type"]])
        elif op == b"snapshot_accumulator":
            yield from self.snapshot("accumulator", freeze(acc))
        elif op == b"merge":
            others = [thaw(self.load("accumulator", item)) for item in args]
            updated = self.function.merge(acc, others)
            if updated is not None:
                self.state[key] = updated
        else:
            raise ValueError(f"unknown aggregate operation {op!r}")


class FrameTooLarge(Exception):
    pass


def send(kind, bundle_id, payload):
    if len(payload) + header.size > limit:
        raise FrameTooLarge(f"output frame exceeds limit {limit}")
    wire.write(header.pack(len(payload), magic, kind, bundle_id))
    wire.write(payload)


def emit(bundle_id, operation, payload):
    reader = Reader(payload)
    name, last = reader.blob(), reader.number(">B")
    if name != operation.name or last > 1:
        raise ValueError("unexpected transform or final flag")
    prefix = blob(name)
    pending = None
    for output in operation.process_element(reader.read()):
        if pending is not None:
            send(3, bundle_id, prefix + b"\x00" + pending)
        pending = output
    if pending is not None:
        send(3, bundle_id, prefix + bytes([last]) + pending)
    return last


def run():
    operation = active = None
    last = False
    while True:
        raw = source.read(header.size)
        if not raw:
            return
        size, version, kind, bundle_id = header.unpack(raw)
        try:
            if version != magic or size + header.size > limit:
                raise ValueError("invalid frame header")
            payload = source.read(size)
            if len(payload) != size:
                raise EOFError("truncated frame")
            ack = b"\x01"
            if kind == 1 and active is None and payload[:1] == b"\x01":
                # A pooled interpreter can switch transforms between bundles.
                # Re-registration also starts an independent aggregate state.
                if operation is not None:
                    operation.close()
                operation = Operation(json.loads(payload[1:]))
            elif kind == 1 and payload == b"\x02" and active is None and operation is not None:
                active, last = bundle_id, False
            elif kind == 3 and bundle_id == active and not last:
                last = emit(bundle_id, operation, payload)
            elif kind == 1 and payload == b"\x03" and bundle_id == active:
                active, ack = None, b"\x02"
            elif kind == 1 and payload == b"\x04" and active is None:
                if operation is not None:
                    operation.close()
                send(2, bundle_id, ack)
                wire.flush()
                return
            else:
                raise ValueError("invalid worker lifecycle transition or bundle ID")
            send(2, bundle_id, ack)
            wire.flush()
        except Exception as exc:
            code = 413 if isinstance(exc, FrameTooLarge) else 500
            # Keep the exception type and message when truncating the traceback.
            message = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"
            data = message.encode("utf-8", "replace")[:max(0, limit - header.size - 5)]
            send(2, bundle_id, struct.pack(">BI", 3, code) + data.decode("utf-8", "ignore").encode())
            wire.flush()
            return


run()
