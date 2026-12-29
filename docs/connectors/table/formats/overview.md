# 格式

格式定义了如何在消息或文件的字节序列与表中的列之间转换数据。`flink-formats` 提供消息级的序列化和反序列化接口，以及面向 `RowData` 的 Parquet、ORC、Avro 和 Protobuf 读写接口。下列六种格式都可以在[动态表连接器](../overview.md)中通过 SQL 选用。

| 格式 | 读写单位 | 数据表示 |
| --- | --- | --- |
| [JSON](#json) | 一条 JSON 消息 | 可用 Serde 编解码的 Rust 类型 `T` |
| [CSV](#csv) | 一条记录或包含多条记录的 UTF-8 文档 | `CsvRecord` |
| [Parquet](#parquet) | 按行组（Row Group）组织的列式文件 | `RowData`、`ParquetColumnarBatch` |
| [ORC](#orc) | 按条带（Stripe）组织的列式文件 | `RowData`、`OrcVectorizedBatch` |
| [Avro](#avro) | 一条二进制消息或一个容器文件 | `RowData` |
| [Protobuf](#protobuf) | 一条二进制消息 | `RowData` |

> **兼容性提示**　Rust-Flink 的 Parquet 和 ORC 使用自有的列式布局。当前实现无法读取 Java、Spark 或 Hive 生成的标准 Parquet 或 ORC 文件，写出的文件也无法由标准读取器解析。详见[文件布局与兼容性](#文件布局与兼容性)。

## 消息的序列化与反序列化

[`SerializationSchema<T>` 和 `DeserializationSchema<T>`](../../../../crates/flink-formats/src/lib.rs) 分别用于写入和读取单条消息。`serialize` 将一个值转换为 `Vec<u8>`，`deserialize` 将消息字节转换为一个值。

如果格式允许跳过解析失败的消息，可以调用 `deserialize_or_skip`。`Ok(None)` 表示跳过当前消息，后续消息仍可继续处理。

### JSON

[`JsonFormat<T>`](../../../../crates/flink-formats/src/json.rs) 默认输出紧凑的 JSON。可通过 `JsonOptions` 的 `pretty` 选项启用缩进，通过 `fields` 指定顶层字段名。

启用 `fail_on_missing_field` 后，即使字段允许取空值，记录中也必须包含该字段。例如，声明了可空字段 `note` 时，`{"note":null}` 提供了该字段，`{}` 则缺少该字段。要跳过解析失败的消息，可以启用 `ignore_parse_errors` 并调用 `deserialize_or_skip`。这两个选项不能同时启用。

### CSV

[`CsvFormat`](../../../../crates/flink-formats/src/csv.rs) 使用 `CsvRecord` 表示一条记录，每个字段的类型为 `Option<String>`。默认以逗号分隔字段，使用双引号引用字段，写出时以 CRLF 结束每条记录。

通过 `CsvOptions` 可以配置分隔符、引号、转义符、表头、行分隔符和空值标记。例如，将 `null_literal` 设为 `\N` 后，未加引号的 `\N` 表示空值，加引号的 `"\N"` 表示字符串。

`deserialize` 要求消息中恰好有一条数据记录。要在一条消息中处理多条记录，请使用 `serialize_records` 和 `deserialize_records`。如果配置了表头，每条消息只写入和校验一次表头。

## 表结构与列投影

Parquet、ORC、Avro 和 Protobuf 使用 `flink-table-common` 的表类型。`Schema` 描述列名、各列的逻辑类型（`LogicalType`）和可空性。`RowData` 保存各列的值（`FieldValue`）及行的变更类型（`RowKind`）。

使用 `from_schema` 可以将表结构转换为 `ParquetSchema`、`OrcTypeDescription`、`AvroSchema` 或 `PbMessageDescriptor`，使用 `to_schema` 可以还原表结构。

写入时，编码器按列的逻辑类型将 `RowData` 转换为字节。读取时，解码器恢复字段值，并保留插入、更新前、更新后或删除标记。例如，`LogicalType::Timestamp` 对应 `FieldValue::Timestamp`，`LogicalType::Decimal` 对应 `FieldValue::BigInt`。

列式文件读取器和 Avro、Protobuf 的单条消息解码器都支持列投影。

- `with_projection` 按从 0 开始的列索引选择列。
- `with_projected_columns` 按列名选择列。

默认读取所有列。投影结果按照指定的顺序排列。列索引越界、列名不存在或重复选择同一列时，返回 `ErrorCode::Config`。

例如，表的前三列依次为 `id`、`name` 和 `payload`。要先读取 `payload`，再读取 `id`，可以使用 `with_projected_columns(&["payload", "id"])` 或 `with_projection(vec![2, 0])`。下面的示例中，`schema` 是完整的表结构，`rows` 是待写入的 `Vec<RowData>`。

```rust
use flink_formats::{ParquetBulkWriter, ParquetColumnarRowInputFormat, ParquetFormatOptions};

let mut writer = ParquetBulkWriter::new(
    schema.clone(),
    ParquetFormatOptions { row_group_size: 2 },
);
for row in &rows {
    writer.write(row)?;
}
let bytes = writer.finish()?;

let reader = ParquetColumnarRowInputFormat::new(schema)
    .with_projected_columns(&["payload", "id"])?;
let projected = reader.read(&bytes)?;
```

这里的投影只需解码选中的列。读取器接收的是完整的文件字节，投影不会减少[文件系统](../../../deployment/filesystems/overview.md)读取的字节数。

## 列式文件

Parquet 和 ORC 的批量写入器通过 `write` 逐行接收数据，在调用 `finish` 时生成文件字节。行组和条带的大小都以行数为单位，默认值为 1024，必须大于 0。读取时，请提供与写入时一致的完整 `Schema`，再根据需要选择列。

### Parquet

`ParquetSchema` 描述表结构。`ParquetBulkWriter` 按 `ParquetFormatOptions` 中的 `row_group_size` 将记录划分为行组。

[`ParquetColumnarRowInputFormat`](../../../../crates/flink-formats/src/parquet/parquet_columnar_row_input_format.rs) 的 `read` 返回 `Vec<RowData>`，`read_batches` 为每个行组返回一个 `ParquetColumnarBatch`。在上例中，行组大小为 2，写入 4 行后可以读到 2 个批次。

### ORC

`OrcTypeDescription` 描述表结构。`OrcBulkWriter` 按 `OrcFormatOptions` 中的 `stripe_size` 将记录划分为条带。

[`OrcColumnarRowInputFormat`](../../../../crates/flink-formats/src/orc/orc_columnar_row_input_format.rs) 的 `read` 返回 `Vec<RowData>`，`read_batches` 为每个条带返回一个 `OrcVectorizedBatch`。两种列式批次都用 `columns` 保存各列的值，用 `kinds` 保存每一行的变更类型。调用 `to_rows` 可以将批次转换回行。

### 文件布局与兼容性

[`magic`、`column_file` 和 `groups`](../../../../crates/flink-formats/src/lib.rs) 分别定义文件标识、写入布局和读取方式。Parquet 文件以 `PAR1` 开头和结尾，ORC 文件以 `ORC` 开头、以 `ORC\x07` 结尾。

每个数据块先记录行的变更类型，再逐列写入非空值位图和字段值。文件末尾依次保存 JSON 页脚、以小端序编码的 4 字节页脚长度和结束标识。页脚记录各数据块的起始位置、行数、各列的结束位置和统计信息。

当前实现不支持列式文件压缩，也不读写 Apache Parquet 的 Thrift 页脚或 Apache ORC 的 Protobuf 元数据。仅凭文件扩展名或开头的魔数无法判断文件是否可读。

## Avro

[`AvroSchema`](../../../../crates/flink-formats/src/avro/avro_row_data_serialization_schema.rs) 的 `validate` 检查列名是否为空或重复。`to_json` 生成记录定义，添加 `_row_kind` 字段，并在 `flink` 属性中保存表结构。`from_json` 依赖该属性还原 `Schema`。

- **单条消息**　使用 `AvroRowDataSerializationSchema` 编码一行，使用 `AvroRowDataDeserializationSchema` 解码。可在解码前指定列投影。
- **容器文件**　使用 `AvroBulkWriter` 逐行写入，调用 `finish` 获得以 `Obj\x01` 开头的文件字节。使用 `AvroContainerReader::read` 读取整个容器。

写入器在文件头中写入 `avro.schema`，每个数据块包含一条记录，使用固定的 16 字节同步标记 `FlinkRustAvro001`。读取器将每个块后的同步标记与文件头中的标记进行比较。当前容器实现不支持压缩，读取时要求元数据中只有 `avro.schema` 一项。

## Protobuf

[`PbMessageDescriptor`](../../../../crates/flink-formats/src/protobuf/pb_row_data_serialization_schema.rs) 的 `fields` 方法按表中列的顺序生成 `PbFieldDescriptor`，字段编号从 1 开始。请保持读写双方的列顺序一致。

`PbRowDataSerializationSchema` 将一行编码为一条消息，省略值为 `NULL` 的可空字段。`PbRowDataDeserializationSchema` 按字段编号和编码类型（`PbWireType`）解码。

| 编码类型 | 逻辑类型 |
| --- | --- |
| `Varint` | `Boolean`、`TinyInt`、`SmallInt`、`Int`、`BigInt`、`Decimal`、`Timestamp` |
| `I64` | `Double` |
| `Len` | `VarChar`、`VarBinary` |
| `I32` | `Float` |

默认的变更类型为 `RowKind::Insert`。其他变更类型写入编号为 `536870911` 的字段。解码时，如果选中的非空列缺失，解码器会返回错误。

## 与 SQL 的集成

在 `CREATE TABLE` 的 `WITH` 子句中使用 `format` 指定格式。`filesystem` 和 `kafka` 都支持下列六种格式。Kafka 还可用 `value.format` 指定消息值的格式。两种写法只能选一种。

[`register_builtin_format_factories`](../../../../crates/flink-formats/src/lib.rs) 将每个工厂同时注册到解码和编码两个命名空间。SQL Gateway 创建会话时自动完成注册。直接使用 `TableEnvironment` 时，请先[注册内置工厂](../overview.md#注册内置工厂)。

`flink-table-common` 提供 [`FormatFactory`、`DecodingFormatFactory` 和 `EncodingFormatFactory`](../../../../crates/flink-table-common/src/factories/format_factory.rs) 接口。解码和编码工厂分别创建 [`DecodingFormat`](../../../../crates/flink-table-common/src/connector/format/decoding_format.rs) 和 [`EncodingFormat`](../../../../crates/flink-table-common/src/connector/format/encoding_format.rs)，再由格式根据表结构创建运行时解码器和编码器。

| `format` | 格式工厂 | 表中一行的编码方式 |
| --- | --- | --- |
| `parquet` | [`ParquetFileFormatFactory`](../../../../crates/flink-formats/src/parquet/parquet_file_format_factory.rs) | 使用与 `ParquetBulkWriter` 相同的文件布局。 |
| `orc` | [`OrcFileFormatFactory`](../../../../crates/flink-formats/src/orc/orc_file_format_factory.rs) | 使用与 `OrcBulkWriter` 相同的文件布局。 |
| `avro` | [`AvroFormatFactory`](../../../../crates/flink-formats/src/avro/avro_format_factory.rs) | 按表结构编码为一条 Avro 二进制消息，不带容器文件头。 |
| `protobuf` | [`PbFormatFactory`](../../../../crates/flink-formats/src/protobuf/pb_format_factory.rs) | 按列的顺序分配字段编号，编码为一条 Protobuf 消息。 |
| `json` | [`JsonFormatFactory`](../../../../crates/flink-formats/src/json_format_factory.rs) | 用列名作为 JSON 对象的属性名。 |
| `csv` | [`CsvFormatFactory`](../../../../crates/flink-formats/src/csv_format_factory.rs) | 按列的顺序写出一条 CSV 记录。 |

六种[格式工厂](../../../../crates/flink-formats/src/format_factory.rs)创建的格式都声明 `ChangelogMode::insert_only()`，在动态表中只支持插入行。直接使用前述二进制格式的 Rust 接口时，仍可编码和还原其他变更类型。

### 格式选项

以下选项均为可选项。表中列出使用 `format` 时的完整键名。如果使用 `'value.format' = 'json'`，则需将 `json.pretty` 写为 `value.json.pretty`，其他选项以此类推。

| 选项名 | 默认值 | 说明 |
| --- | --- | --- |
| `parquet.row-group-size` | `1024` | 每个行组的行数，必须大于 0。 |
| `orc.stripe-size` | `1024` | 每个条带的行数，必须大于 0。 |
| `avro.ignore-parse-errors` | `false` | 跳过无法解码的 Avro 消息。 |
| `protobuf.ignore-parse-errors` | `false` | 跳过无法解码的 Protobuf 消息。 |
| `json.ignore-parse-errors` | `false` | 跳过解析或字段类型转换失败的消息。 |
| `json.fail-on-missing-field` | `false` | 缺少字段时报错。不能与 `json.ignore-parse-errors` 同时启用。 |
| `json.encode.ignore-null-fields` | `false` | 写出 JSON 对象时省略值为 `NULL` 的字段。 |
| `json.timestamp-format.standard` | `SQL` | 日期和时间之间使用空格。设为 `ISO-8601` 时使用 `T`。 |
| `json.pretty` | `false` | 输出带缩进的 JSON。 |
| `csv.field-delimiter` | `,` | 字段分隔符，使用单个字符。 |
| `csv.quote-character` | `"` | 引号字符，使用单个字符。 |
| `csv.escape-character` | 无 | 引号内的转义字符。未设置时，写入器将引号写两次。 |
| `csv.null-literal` | 空字符串 | 未加引号的空字段默认表示 `NULL`，`""` 表示空字符串。 |
| `csv.line-delimiter` | `\r\n` | 写出记录时使用的行分隔符。 |
| `csv.ignore-parse-errors` | `false` | 跳过解析或字段类型转换失败的记录。 |

### 使用文件表写入和回读

可以用 [DataGen 向 Parquet 表写入数据](../overview.md#将生成的数据写入文件并回读)，也可以直接用 `VALUES` 写入。下面的 CSV 示例取自 [SQL Gateway 的跨会话测试](../../../../crates/flink-sql-gateway/src/tests.rs)，将测试的临时路径写作 `/tmp/m7/events.csv`。请使用新的输出目录，在第一个会话中逐条执行建表和写入语句。

```sql
CREATE TABLE events (id INT, label STRING) WITH (
  'connector' = 'filesystem',
  'path' = '/tmp/m7/events.csv',
  'format' = 'csv'
);

INSERT INTO events VALUES (1, 'north,west'), (2, '南');
```

关闭写入会话，在新会话中执行相同的 `CREATE TABLE` 语句，再执行以下查询。

```sql
SELECT * FROM events;
```

查询返回两行。第一行的 `label` 为 `north,west`，其中的逗号保留在同一个字段内。第二行的 `label` 为 `南`。

[文件表汇](../../../../crates/flink-connectors/src/file/filesystem_table_factory.rs)为每一行写一个 `part-*` 文件，即使路径以 `.csv` 结尾，写入目标仍是目录。设置行组或条带大小不会将多行合并到一个文件中。Parquet 和 ORC 解码器的 `deserialize_batch` 可以读回批量写入器生成的多行文件。

## 验证

M7 全阶段正式签收（2026-12-27）时，全工作区通过 835 项测试，失败 0 项，忽略 0 项。在工作区根目录执行以下命令可验证格式及其 SQL 绑定。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-formats
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-it --test m7_connectors_and_sql_2pc_e2e
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-sql-gateway filesystem_json_and_csv_round_trip_across_sessions
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-it --test m7_remote_fs_and_formats_e2e
```

- [格式工厂测试](../../../../crates/flink-formats/src/factory_tests.rs)中的 `all_formats_roundtrip_physical_types_and_project_in_requested_order` 核对六种格式的物理类型和列投影顺序。`rejects_unknown_and_malformed_options_in_both_directions` 验证解码和编码工厂都会拒绝未知选项和非法取值。
- [SQL 集成测试](../../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)中的 `sql_datagen_round_trips_filesystem_formats_and_kafka_json` 分别以 `parquet`、`json`、`avro`、`orc`、`protobuf` 创建 `filesystem` 表，执行 `INSERT INTO ... SELECT` 写入三行，再用 `SELECT *` 回读，逐一核对 `Schema` 和行数据。
- [SQL Gateway 测试](../../../../crates/flink-sql-gateway/src/tests.rs)中的 `filesystem_json_and_csv_round_trip_across_sessions` 分别验证 JSON 和 CSV 的文件内容、写入行数以及新会话中回读的两行数据。
- [远端文件系统集成测试](../../../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs)中的 `remote_parquet_orc_avro_and_protobuf_preserve_rows_and_push_down_projection` 通过模拟的远端文件系统读回四种格式的数据，核对完整行、变更类型和投影结果。测试还会破坏未选中的字符串列，验证读取全部列时出错，而只读取 `payload` 和 `id` 时仍能返回预期结果。

## 相关文档

- [动态表连接器与工厂绑定](../overview.md)
- [Table API 与 SQL 概览](../../../dev/table/overview.md)
- [文件系统](../../../deployment/filesystems/overview.md)
- [DataStream 文件连接器](../../datastream/file.md)
- [flink-formats 模块与接口参考](../../../internals/crates-reference.md#flink-formats)
- [格式接口源码](../../../../crates/flink-formats/src/lib.rs)
