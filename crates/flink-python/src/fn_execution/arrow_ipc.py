"""Standard-library Arrow IPC support for the embedded scalar worker."""

import struct


def _read(buf, pos, fmt):
    if pos < 0:
        raise ValueError("negative Arrow metadata offset")
    return struct.unpack_from("<" + fmt, buf, pos)[0]


class _Table:
    def __init__(self, data, ref):
        self.data = data
        self.pos = ref + _read(data, ref, "I")
        self.vtable = self.pos - _read(data, self.pos, "i")
        self.size = _read(data, self.vtable, "H")

    def field(self, slot):
        index = 4 + slot * 2
        off = _read(self.data, self.vtable + index, "H") if index < self.size else 0
        return self.pos + off if off else None

    def number(self, slot, fmt):
        pos = self.field(slot)
        return _read(self.data, pos, fmt) if pos is not None else 0

    def child(self, slot):
        pos = self.field(slot)
        if pos is None:
            raise ValueError("missing Arrow metadata")
        return _Table(self.data, pos)

    def vector(self, slot, width):
        pos = self.field(slot)
        if pos is None:
            return range(0)
        pos += _read(self.data, pos, "I")
        count = _read(self.data, pos, "I")
        end = pos + 4 + count * width
        if end > len(self.data):
            raise ValueError("truncated Arrow vector")
        return range(pos + 4, end, width)


def _messages(data):
    pos = 0
    while True:
        marker, size = struct.unpack_from("<Ii", data, pos)
        pos += 8
        if marker != 0xffffffff or size < 0 or size % 8:
            raise ValueError("invalid Arrow IPC prefix")
        if not size:
            if pos != len(data):
                raise ValueError("trailing Arrow bytes")
            return
        meta = memoryview(data)[pos:pos + size]
        msg = _Table(meta, 0)
        pos += size
        length = msg.number(3, "q")
        if (len(meta) != size or msg.number(0, "h") not in (3, 4)
                or length < 0 or length % 8 or pos + length > len(data)):
            raise ValueError("invalid Arrow IPC message")
        yield msg.number(1, "B"), msg.child(2), memoryview(data)[pos:pos + length]
        pos += length


def _arrow_type(ty):
    return {"TinyInt": 2, "SmallInt": 2, "Int": 2, "BigInt": 2,
            "Float": 3, "Double": 3, "VarChar": 5, "Boolean": 6}[ty]


def _schema(schema, types):
    fields = schema.vector(1, 4)
    if schema.number(0, "h") or len(fields) != len(types):
        raise ValueError("Arrow input schema mismatch")
    names = []
    for pos, logical in zip(fields, types):
        field = _Table(schema.data, pos)
        name = field.vector(0, 1)
        tag = field.number(2, "B")
        ty = field.child(3)
        if (tag != _arrow_type(logical) or field.field(4) or field.vector(5, 4)
                or (tag == 2 and (ty.number(0, "i"), ty.number(1, "B")) != (64, 1))
                or (tag == 3 and ty.number(0, "h") != 2)):
            raise ValueError("invalid Arrow input type")
        names.append(bytes(field.data[name.start:name.stop]).decode())
    if len(set(names)) != len(names):
        raise ValueError("duplicate Arrow input names")
    return names


def _bit(bits, i):
    return bool(bits[i // 8] & (1 << (i % 8)))


def _columns(batch, body, types):
    n = batch.number(0, "q")
    nodes = batch.vector(1, 16)
    buffers = iter(batch.vector(2, 16))
    if n < 0 or len(nodes) != len(types) or batch.field(3):
        raise ValueError("invalid Arrow record batch")
    end = 0

    def buffer():
        nonlocal end
        start, size = struct.unpack_from("<qq", batch.data, next(buffers))
        if start < end or start % 8 or size < 0 or start + size > len(body):
            raise ValueError("invalid Arrow buffer")
        end = start + size
        return body[start:end]

    columns = []
    for node, logical in zip(nodes, types):
        length, nulls = struct.unpack_from("<qq", batch.data, node)
        valid, values = buffer(), buffer()
        if length != n or (valid and len(valid) * 8 < n) or not 0 <= nulls <= n:
            raise ValueError("invalid Arrow field node")
        tag = _arrow_type(logical)
        if tag == 5:
            text = buffer()
            if len(values) < 4 * (n + 1) or _read(values, 0, "i") != 0:
                raise ValueError("invalid Arrow string offsets")
            column = []
            start = 0
            for i in range(n):
                stop = _read(values, 4 * (i + 1), "i")
                if not start <= stop <= len(text):
                    raise ValueError("invalid Arrow string range")
                column.append(bytes(text[start:stop]).decode())
                start = stop
        elif tag == 6:
            if len(values) * 8 < n:
                raise ValueError("truncated Arrow booleans")
            column = [_bit(values, i) for i in range(n)]
        else:
            if len(values) != 8 * n:
                raise ValueError("invalid Arrow numeric buffer")
            column = [v for v, in struct.iter_unpack("<q" if tag == 2 else "<d", values)]
        for i, value in enumerate(column):
            column[i] = None if valid and not _bit(valid, i) else convert(value, logical)
        if column.count(None) != nulls:
            raise ValueError("Arrow null count mismatch")
        columns.append(column)
    if next(buffers, None) is not None or (end + 7) & ~7 != len(body):
        raise ValueError("unexpected Arrow buffers")
    return n, columns


# Write a one-column result using Arrow's V5 Message, Schema and RecordBatch
# tables. All links point forward from their own four-byte offset slot.
def _pad(data):
    data.extend(bytes(-len(data) % 8))


class _Message:
    def __init__(self, tag, length=0):
        self.data = bytearray(4)
        root = self.table(0, 24, [4, 6, 8, 16])
        self.put(root + 4, "hB", 4, tag)
        self.put(root + 16, "q", length)
        self.header = root + 8

    def put(self, pos, fmt, *values):
        struct.pack_into("<" + fmt, self.data, pos, *values)

    def table(self, ref, width, slots):
        vtable = len(self.data)
        self.data.extend(struct.pack("<HH" + "H" * len(slots), 4 + 2 * len(slots), width, *slots))
        _pad(self.data)
        pos = len(self.data)
        self.data.extend(bytes(width))
        self.put(ref, "I", pos - ref)
        self.put(pos, "i", pos - vtable)
        return pos

    def vector(self, ref, count, data):
        self.data.extend(bytes(-(len(self.data) + 4) % 8))
        self.put(ref, "I", len(self.data) - ref)
        self.data.extend(struct.pack("<I", count))
        self.data.extend(data)
        return len(self.data) - len(data)

    def frame(self):
        _pad(self.data)
        return struct.pack("<Ii", 0xffffffff, len(self.data)) + self.data


def _result_schema(tag):
    msg = _Message(1)
    schema = msg.table(msg.header, 8, [0, 4])
    entry = msg.vector(schema + 4, 1, bytes(4))
    field = msg.table(entry, 16, [4, 8, 9, 12])
    msg.put(field + 8, "BB", 1, tag)
    msg.vector(field + 4, 6, b"result\0")
    _pad(msg.data)
    if tag == 2:
        ty = msg.table(field + 12, 12, [4, 8])
        msg.put(ty + 4, "iB", 64, 1)
    elif tag == 3:
        ty = msg.table(field + 12, 8, [4])
        msg.put(ty + 4, "h", 2)
    else:
        msg.table(field + 12, 4, [])
    return msg.frame()


def _bitmap(values):
    bits = bytearray((len(values) + 7) // 8)
    for i, value in enumerate(values):
        if value:
            bits[i // 8] |= 1 << (i % 8)
    return bits


def _result_batch(tag, values):
    n = len(values)
    body = bytearray()
    buffers = bytearray()

    def append(data):
        buffers.extend(struct.pack("<qq", len(body), len(data)))
        body.extend(data)
        _pad(body)

    nulls = values.count(None)
    append(_bitmap([v is not None for v in values]) if nulls else b"")
    if tag == 5:
        data = bytearray()
        offsets = bytearray(4)
        for v in values:
            if v is not None:
                data.extend(v.encode())
            offsets.extend(struct.pack("<i", len(data)))
        append(offsets)
        append(data)
    elif tag == 6:
        append(_bitmap(values))
    else:
        fmt = "<q" if tag == 2 else "<d"
        append(b"".join(struct.pack(fmt, 0 if v is None else v) for v in values))
    msg = _Message(3, len(body))
    batch = msg.table(msg.header, 24, [8, 16, 20])
    msg.put(batch + 8, "q", n)
    msg.vector(batch + 16, 1, struct.pack("<qq", n, nulls))
    msg.vector(batch + 20, len(buffers) // 16, buffers)
    return msg.frame() + body


class ArrowOperation:
    def __init__(self, descriptor, evaluate):
        self.descriptor = descriptor
        self.evaluate = evaluate
        self.output = descriptor["output_type"]
        self.tag = _arrow_type(self.output)
        self.schema = _result_schema(self.tag)
        self.pandas = None
        if descriptor["extra_args"].get("flink.arrow.pandas") == "true":
            try:
                import pandas
            except ModuleNotFoundError as error:
                if error.name != "pandas":
                    raise
            else:
                self.pandas = pandas

    def process(self, payload):
        types = self.descriptor["input_types"]
        messages = _messages(payload)
        tag, schema, body = next(messages)
        if tag != 1 or body:
            raise ValueError("missing Arrow schema")
        names = _schema(schema, types)
        out = bytearray(self.schema)
        for tag, batch, body in messages:
            if tag != 3:
                raise ValueError("expected Arrow record batch")
            n, columns = _columns(batch, body, types)
            if self.pandas is not None:
                dtypes = {2: "Int64", 3: "Float64", 5: "string", 6: "boolean"}
                columns = [self.pandas.Series(col, name=name, dtype=dtypes[_arrow_type(ty)])
                           for col, name, ty in zip(columns, names, types)]
            args = [dict(zip(names, columns))] if self.descriptor["takes_row_as_input"] else columns
            result = self.evaluate(*args)
            if isinstance(result, (str, bytes, dict)) or not hasattr(result, "__iter__"):
                raise TypeError("expected a vectorized result column")
            values = []
            for value in result:
                if len(values) >= n:
                    raise ValueError(f"expected {n} vectorized results, got more")
                if self.pandas is not None and value is self.pandas.NA:
                    value = None
                elif hasattr(value, "item"):
                    value = value.item()
                values.append(convert(value, self.output))
            if len(values) != n:
                raise ValueError(f"expected {n} vectorized results, got {len(values)}")
            out.extend(_result_batch(self.tag, values))
        out.extend(struct.pack("<II", 0xffffffff, 0))
        return bytes(out)
