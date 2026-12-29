# 数据格式指南

当使用 [文件系统连接器](../datastream/filesystem.md)（`filesystem`）、[Apache Kafka 连接器](../datastream/kafka.md)（`kafka`）或 [Apache Pulsar 连接器](../datastream/pulsar.md)（`pulsar`）读写外部数据时，底层存储传输的是原始字节序列。**数据格式（Format）**定义了如何在原始字节序列与表的物理列（`RowData`）之间执行序列化（Encoding）和反序列化（Decoding）。

Rust-Flink 原生内置了 **JSON、CSV、Apache Avro、Apache Parquet、Apache ORC**（以及 **Protocol Buffers**）共六种格式工厂，在 `flink-sql-client` 与 SQL Gateway 会话中开箱即用，无需额外添加任何格式插件 JAR 包。

## 格式与连接器适配矩阵

下表列出了各内置格式的特性、适用连接器以及与其他引擎的数据互通性：

| 格式名称 | SQL `'format'` 标识 | 存储形态 | 支持的 SQL 连接器 | 是否支持列投影下推 | 跨引擎外部文件/消息互通性 |
| :--- | :--- | :--- | :--- | :---: | :--- |
| **JSON** | `'json'` | 文本对象（按列名映射属性） | `filesystem`、`kafka`、`pulsar` | 否（按表列解析对象属性） | **完全标准兼容**（推荐跨语言、跨引擎与前后端系统互通） |
| **CSV** | `'csv'` | 文本行（按列顺序分隔字段） | `filesystem`、`kafka`、`pulsar` | 否（校验整行宽度） | **完全标准兼容**（支持 RFC 风格引号包裹、转义符与自定义空值字面量） |
| **Apache Avro** | `'avro'` | 紧凑二进制记录 / `Obj\x01` 容器 | `filesystem`、`kafka`、`pulsar` | 支持 | 按物理表列派生内建二进制记录（含行变更元数据字段），建议用于 Rust-Flink 管道内部读写 |
| **Apache Parquet** | `'parquet'` | 按行组（Row Group）组织的列式块 | `filesystem`、`kafka`、`pulsar` | 支持 | **Rust-Flink 自有列式布局**（仅限 Rust-Flink 内部读写，不可与外部标准 Parquet 互读） |
| **Apache ORC** | `'orc'` | 按条带（Stripe）组织的列式块 | `filesystem`、`kafka`、`pulsar` | 支持 | **Rust-Flink 自有列式布局**（仅限 Rust-Flink 内部读写，不可与外部标准 ORC 互读） |
| **Protocol Buffers** | `'protobuf'` | 按列序号编码的变长二进制帧 | `filesystem`、`kafka`、`pulsar` | 支持 | 按表列位置（从 `1` 编号）使用标准 Protobuf Wire Type 编码（无变更时兼容同序号 proto3 标量消息） |

> **无需配置 `'format'` 的连接器**：[JDBC](../datastream/jdbc.md)（`'jdbc'`）、[CDC](../datastream/cdc.md)（`'postgres-cdc'` / `'mysql-cdc'`）、[MongoDB](../datastream/mongodb.md)（`'mongodb'`）、[Elasticsearch](../datastream/elasticsearch.md)（`'elasticsearch-8'` / `'elasticsearch-7'`）、`'hbase'`、`'datagen'` 与 `'memory'` 均内置了专属协议编解码器，建表时**切勿**添加 `'format'` 选项。

### `'format'` 与 `'value.format'` 的选项前缀规则

- 在 `filesystem`、`pulsar` 和 `kafka` 中使用 **`'format' = '<格式名>'`** 时，该格式的所有子选项以 `<格式名>.` 开头，例如 `'format' = 'json'` 搭配 **`'json.ignore-parse-errors' = 'true'`**。
- 在 `kafka` 连接器中如果选用等价的 **`'value.format' = '<格式名>'`**，则所有格式子选项都必须同步加上 **`value.`** 前缀，写作 **`'value.json.ignore-parse-errors' = 'true'`**。

## SQL 数据类型与 Schema 映射

所有内置格式均围绕表的物理列定义（`Schema`：包含列名、逻辑类型与 `NOT NULL` 可空性约束）进行严格类型检查。若某列声明为 `NOT NULL`，遇到缺失值或 `NULL` 时解码器和编码器都会直接拒绝（除非启用了对应格式的 `ignore-parse-errors` 跳过整条坏消息）。

| SQL 列数据类型 | JSON 表示与精度保护 | CSV 文本表示 | Avro / Parquet / ORC / Protobuf 二进制表示 |
| :--- | :--- | :--- | :--- |
| `BOOLEAN` | JSON `true` / `false` 布尔字面量 | `true` / `false`（解析时忽略大小写） | 布尔位或单字节变长整数 |
| `TINYINT` / `SMALLINT` / `INT` / `BIGINT` | JSON 精确整数（越界时报错拒绝） | 十进制有符号整数文本 | 有符号定宽或 ZigZag / Varint 变长整数 |
| `FLOAT` / `DOUBLE` | JSON 有限数值（拒绝 `NaN` / `Infinity`） | 十进制浮点数文本（仅限有限值） | IEEE-754 32 位（`I32`）/ 64 位（`I64`）浮点数 |
| `DECIMAL(p, s)` | JSON 精确十进制数（**内置无损回读校验**：若经浮点转换损失小数精度则报错阻断，绝不静默舍入） | 精确十进制小数文本（严格校验总位数 `p` 与小数位数 `s`） | 按标度 `s` 定点缩放后的精确整数表示 |
| `STRING` / `VARCHAR` | JSON UTF-8 字符串 | UTF-8 文本字段（含分隔符、引号或换行时自动加引号转义） | UTF-8 字节序列 |
| `BYTES` / `VARBINARY` | **标准 Base64 编码字符串** | **标准 Base64 编码文本** | 原始定长/变长二进制字节数组 |
| `TIMESTAMP(p)` | 按 `'json.timestamp-format.standard'` 格式化为字符串（`'2026-12-29 09:30:00'` 或 `'2026-12-29T09:30:00'`） | `'yyyy-MM-dd HH:mm:ss[.SSS...]'`（固定空格分隔日期与时间） | 时间戳整数值 |

> **Rust-Flink 说明 / 兼容边界**：六种内置 SQL 格式工厂在动态表中均工作于**仅插入模式（`ChangelogMode::insert_only`）**，不支持将带有 `GROUP BY` 回撤更新（`-U` / `+U` / `-D`）的变更流直接写入使用这些格式的 `filesystem`、`kafka` 或 `pulsar` 表（暂未内置 `debezium-json`、`canal-json` 或 `maxwell-json` 格式标识）。需要将实时聚合更新流落盘展示时，请写入声明了主键的 [JDBC](../datastream/jdbc.md)、[Elasticsearch](../datastream/elasticsearch.md)、[MongoDB](../datastream/mongodb.md) 或 HBase 表。

## 各数据格式详细配置与 SQL 示例

### 1. JSON 格式（`'format' = 'json'`）

JSON 格式按表中的物理列名将一行数据映射为一个顶层 JSON 对象的同名属性（表内列名不允许重复）。

#### SQL `WITH` 参数参考

| 参数名 | 默认值 | 类型 | 说明 |
| :--- | :--- | :--- | :--- |
| `'format'` | 无（必填） | String | 指定为 `'json'`（或在 Kafka 中使用 `'value.format' = 'json'`）。 |
| `'json.ignore-parse-errors'` | `'false'` | Boolean | 解码时是否静默跳过非法 JSON 语法或字段类型转换失败的损坏消息。**注意：不能与 `'json.fail-on-missing-field' = 'true'` 同时启用**。 |
| `'json.fail-on-missing-field'` | `'false'` | Boolean | 解码时若 JSON 对象缺少表结构中声明的某个键，即使该列允许为 `NULL` 也强制报错（例如可空列 `note` 在 `{"note":null}` 中合法，但在 `{}` 中会因缺键报错）。不能与 `'json.ignore-parse-errors' = 'true'` 同时启用。 |
| `'json.encode.ignore-null-fields'` | `'false'` | Boolean | 写出 JSON 对象时，是否直接省略值为 `NULL` 的属性字段以减小消息体积（默认 `'false'` 会写出 `"col": null`）。 |
| `'json.timestamp-format.standard'` | `'SQL'` | String | 时间戳字符串格式标准：`'SQL'` 在日期与时间之间使用空格（如 `'2026-12-29 12:00:00'`）；`'ISO-8601'` 使用字母 `'T'` 分隔（如 `'2026-12-29T12:00:00'`）。 |
| `'json.pretty'` | `'false'` | Boolean | 写出时是否输出带换行与多级缩进的美化 JSON（默认 `'false'` 输出单行紧凑 JSON，推荐生产保持 `'false'` 以兼容按行分隔的文件读取）。 |

#### SQL DDL 示例

```sql
CREATE TABLE payment_events_json (
  pay_id BIGINT NOT NULL,
  merchant_id STRING NOT NULL,
  remark STRING,
  paid_at TIMESTAMP(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'payment_events',
  'properties.bootstrap.servers' = 'kafka://127.0.0.1:9092',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true',
  'json.encode.ignore-null-fields' = 'true',
  'json.timestamp-format.standard' = 'ISO-8601'
);
```

### 2. CSV 格式（`'format' = 'csv'`）

CSV 格式按表结构中物理列的声明顺序依次编码每列字段（表至少需要包含一列）。当文本字段内部包含字段分隔符、引号或换行符时，编码器会自动使用引号包裹该字段。

#### SQL `WITH` 参数参考

| 参数名 | 默认值 | 类型 | 说明 |
| :--- | :--- | :--- | :--- |
| `'format'` | 无（必填） | String | 指定为 `'csv'`。 |
| `'csv.field-delimiter'` | `','` | Char | 单字符字段分隔符。支持普通单字符或转义写法 `'\t'`（制表符 TSV）、`'|'`、`';'` 等。 |
| `'csv.quote-character'` | `'"'` | Char | 包裹特殊字段的单字符引号。 |
| `'csv.escape-character'` | 未设置 | Char | 引号内部的单字符转义符（如 `'\\'`）。未设置时，编码器按标准 CSV 规范将字段内的引号连续重复写两次（如 `""`）。 |
| `'csv.null-literal'` | `''`（空串） | String | 表示 SQL `NULL` 的字面量标记。默认情况下，**未加引号**的空字段（如 `1,,east` 中间列）解析为 `NULL`，而**加了引号**的 `1,"",east` 解析为空字符串 `""`。若设为 `'\\N'`，则未加引号的 `\N` 解析为 `NULL`，加引号的 `"\N"` 保留为普通字符串。 |
| `'csv.line-delimiter'` | `'\r\n'` | String | 写出每条 CSV 记录末尾追加的行结束符，支持 `'\r\n'`（CRLF）、`'\n'`（LF）或 `'\r'`。 |
| `'csv.ignore-parse-errors'` | `'false'` | Boolean | 解码时是否跳过列数不匹配、引号未闭合或字段类型转换失败的损坏记录。 |

#### 可直接运行的 CSV 读写验证示例

以下脚本在 `flink-sql-client embedded` 中验证包含英文逗号与中文字符的 CSV 字段自动引号保护与跨表回读：

```bash
CSV_DIR=$(mktemp -d /tmp/rust-flink-csv.XXXXXX)

cat > "$CSV_DIR/csv_demo.sql" <<SQL
CREATE TABLE region_labels (
  region_id INT NOT NULL,
  label STRING,
  note STRING
) WITH (
  'connector' = 'filesystem',
  'path' = 'file://$CSV_DIR/data',
  'format' = 'csv',
  'csv.field-delimiter' = ',',
  'csv.null-literal' = 'NULL',
  'csv.line-delimiter' = '\n'
);

INSERT INTO region_labels VALUES
  (1, 'north,west', NULL),
  (2, '华南大区', '核心仓');

SELECT region_id, label, note FROM region_labels;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f "$CSV_DIR/csv_demo.sql"

rm -rf "$CSV_DIR"
```

![使用 flink-sql-client 执行 CSV 动态表读写及 JSON、Avro、Parquet 格式编解码实跑输出](../../assets/screenshots/connectors_table_formats_cli.png)

### 3. Apache Avro 格式（`'format' = 'avro'`）

Avro 格式自动根据建表 DDL 的物理列结构派生对应的 Avro 记录 Schema，无需手写外部 `.avsc` Schema 文件：
- 在 SQL 动态表（`kafka`、`pulsar`、`filesystem`）中，每行编码为一条独立的紧凑 Avro 二进制记录消息，支持按列下标或列名下推投影解码；
- 在 Rust 原生编程接口中，除单消息 `AvroRowDataSerializationSchema` / `AvroRowDataDeserializationSchema` 外，还提供带 `Obj\x01` 文件头、`avro.schema` 元数据与 16 字节同步标记的 `AvroBulkWriter` / `AvroContainerReader` 容器文件读写器。

#### SQL `WITH` 参数参考

| 参数名 | 默认值 | 类型 | 说明 |
| :--- | :--- | :--- | :--- |
| `'format'` | 无（必填） | String | 指定为 `'avro'`。 |
| `'avro.ignore-parse-errors'` | `'false'` | Boolean | 解码时是否跳过字节截断或类型不匹配的损坏 Avro 消息。 |

#### SQL DDL 示例

```sql
CREATE TABLE pulsar_orders_avro (
  order_id BIGINT NOT NULL,
  sku_code STRING NOT NULL,
  quantity INT NOT NULL
) WITH (
  'connector' = 'pulsar',
  'service-url' = 'mem://avro-bus',
  'topics' = 'orders_avro_topic',
  'subscription-name' = 'avro_reader_sub',
  'format' = 'avro',
  'avro.ignore-parse-errors' = 'false'
);
```

### 4. Apache Parquet 格式（`'format' = 'parquet'`）

Parquet 格式按行组（Row Group）将记录组织为列式数据块，每个数据块按列存储非空位图、字段值与块级统计页脚，并在读取时支持按投影列（Projection）只解码选中的目标列。

#### SQL `WITH` 参数参考

| 参数名 | 默认值 | 类型 | 说明 |
| :--- | :--- | :--- | :--- |
| `'format'` | 无（必填） | String | 指定为 `'parquet'`。 |
| `'parquet.row-group-size'` | `'1024'` | Integer | 每个行组（Row Group）包含的最大行数，必须为大于 `0` 的正整数。 |

#### SQL DDL 示例

```sql
CREATE TABLE warehouse_fact_sales_parquet (
  sale_id BIGINT NOT NULL,
  store_id INT NOT NULL,
  net_amount BIGINT NOT NULL
) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///tmp/warehouse/fact_sales_parquet',
  'format' = 'parquet',
  'parquet.row-group-size' = '2048'
);
```

### 5. Apache ORC 格式（`'format' = 'orc'`）

ORC 格式按条带（Stripe）将记录组织为向量化列式批次（`OrcVectorizedBatch`），同样支持只解码目标投影列而跳过未选中列的反序列化开销。

#### SQL `WITH` 参数参考

| 参数名 | 默认值 | 类型 | 说明 |
| :--- | :--- | :--- | :--- |
| `'format'` | 无（必填） | String | 指定为 `'orc'`。 |
| `'orc.stripe-size'` | `'1024'` | Integer | 每个条带（Stripe）包含的最大行数，必须为大于 `0` 的正整数。 |

#### SQL DDL 示例

```sql
CREATE TABLE warehouse_fact_sales_orc (
  sale_id BIGINT NOT NULL,
  store_id INT NOT NULL,
  net_amount BIGINT NOT NULL
) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///tmp/warehouse/fact_sales_orc',
  'format' = 'orc',
  'orc.stripe-size' = '2048'
);
```

### 6. Protocol Buffers 格式（`'format' = 'protobuf'`）

除上述五种常用格式外，Rust-Flink 还内置了免 `.proto` 编译的 `'protobuf'` 动态表格式：按 SQL 建表语句中物理列的先后顺序，从 `1` 开始依次分配 Protobuf 字段编号（`1, 2, ..., N`），值为 `NULL` 的可空字段在编码时自动省略（非空列缺失时解码报错）：

| 参数名 | 默认值 | 类型 | 说明 |
| :--- | :--- | :--- | :--- |
| `'format'` | 无（必填） | String | 指定为 `'protobuf'`。 |
| `'protobuf.ignore-parse-errors'` | `'false'` | Boolean | 解码时是否跳过损坏或缺少必填非空字段的 Protobuf 二进制消息。 |

## 压缩配置与列式文件布局兼容边界

在迁移现有 Apache Flink SQL 脚本或规划跨引擎数据湖存储时，请务必留意以下关于压缩参数与列式文件格式的真实边界：

> **Rust-Flink 说明 / 兼容边界**：
> 1. **列式与二进制格式的压缩配置边界**：当前内置的 `parquet`、`orc` 与 `avro` 格式均采用**未压缩（Uncompressed）原生字节布局**，工厂选项校验器**不接受** `'parquet.compression'`、`'orc.compress'`、`'avro.codec'` 或文件级 `gzip`/`snappy`/`zstd` 压缩选项。如果在 `CREATE TABLE ... WITH (...)` 中写入上述 Java Flink 专属压缩键，建表校验会立即拒绝未知选项以避免出现“配置看似生效、实则未压缩”的静默偏差。（注：引擎内部集群节点间的网络 Shuffle 传输压缩独立通过网络层 `CompressionConfig` 配置，与表连接器文件格式无关。）
> 2. **Parquet 与 ORC 自有文件布局（不支持跨引擎互读）**：
>    - Rust-Flink 内置的 `parquet`（以 `PAR1` 魔数头尾标识）和 `orc`（以 `ORC` / `ORC\x07` 魔数头尾标识）采用引擎自有的列式数据块与末尾 JSON 页脚结构，不读写 Apache Parquet 标准 Thrift 页脚或 Apache ORC 标准 Protobuf 元数据；
>    - 因此，内置 `parquet` 与 `orc` 格式**仅适用于 Rust-Flink 作业或 SQL 会话之间的自写自读**，**无法**读取由 Java Flink、Apache Spark、Hive、Trino 或 PyArrow 生成的标准 Parquet / ORC 文件，写出的文件也无法被上述外部引擎解析；
>    - **跨系统文件交换推荐方案**：若产物需要供外部引擎（如 Spark、Hive、ClickHouse、Python Pandas）直接消费，或需要读取外部系统产出的文件，请在 SQL `WITH` 中选用标准互通的 **`'format' = 'json'`** 或 **`'format' = 'csv'`**；若必须读写标准生态 Parquet / ORC 文件，也可将使用官方 Java Parquet/ORC 连接器的 Apache Flink 2.0.0 作业打包为 `.jar` 提交运行，详见 [Java Flink 2.0.0 JAR 兼容指南](../../dev/java-jar/overview.md)。
> 3. **SQL `filesystem` 表汇单行文件粒度提示**：在 SQL 会话中通过 `FileSystemTableFactory` 写入目录时，表汇为每一行输出一个独立的 `part-*` 文件（即使调大 `'parquet.row-group-size'` 或 `'orc.stripe-size'` 也不会在 SQL 表汇中把多行合并进单个文件）；若需要在单个列式文件内按指定行组/条带大小打包多行数据，请在原生 Rust 代码中使用 `ParquetBulkWriter` 或 `OrcBulkWriter`（写出的多行文件同样可被 SQL `filesystem` 表源自动按批次完整读回）。

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [文件系统连接器](../datastream/filesystem.md)
- [Apache Kafka 连接器](../datastream/kafka.md)
- [Apache Pulsar 连接器](../datastream/pulsar.md)
- [Table API 与 SQL 总览](../../dev/table/overview.md)
