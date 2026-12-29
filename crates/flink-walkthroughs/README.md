# Rust-Flink 新手演练

在工作区根目录运行以下命令。三套演练共用 [main.rs](src/main.rs) 中的示例入口，输入是有限的记录序列。每次运行都会创建独立的本地环境，内置 JDBC 连接器在进程内保存表数据，无需启动数据库。

```bash
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu run -p flink-walkthroughs --target-dir /tmp/flink-m13s1-walkthrough-target
```

## 1. 观察账户状态何时过期

[run_fraud_detection](src/fraud_detection.rs) 按 `account_id` 分区。按时间戳非递减的顺序输入交易，用毫秒时间戳推进虚拟处理时钟。金额小于 1.00 时，算子写入标记并保存一分钟后的截止时间。重复的小额交易会替换旧定时器，普通交易保留标记。有效期内金额大于 500.00 时，算子输出一次告警并清理该账户的状态和定时器。

示例中账户 3 和 4 都在第 0 毫秒被标记。账户 3 在第 59,999 毫秒触发告警。账户 4 在第 60,000 毫秒先到期，再处理大额交易。把账户 4 的大额交易提前 1 毫秒，重新运行即可看到两条告警。

## 2. 核对小时报表

[run_spend_report](src/spend_report.rs) 从 `transactions` 读取交易，取每笔交易所在 UTC 小时的起点作为 `log_ts`。Table API 按 `(account_id, log_ts)` 分组，对 `amount` 求和并写入以这两列为主键的 `spend_report`。金额沿用 Java 演练的双精度浮点类型。

账户 3 在第一个小时的消费为 800.75。恰好发生在第 3,600,000 毫秒的 15.25 计入下一小时。报表直接从汇表读回，空窗口不会生成行。

## 3. 对照 SQL、物理计划和结果

打开[指标查询](src/streaming_sql_metrics/mod.rs)，再从下往上阅读终端中的执行计划。[执行代码](src/streaming_sql_metrics/execution.rs) 根据计划中的列名和各阶段的 Schema 绑定运行时算子。

1. `StreamExecTableSourceScan` 执行下推的 `status_code < 400` 过滤条件。
2. `StreamExecWindowAggregate` 按服务和一分钟滚动窗口计算请求数、总延迟、最小延迟与最大延迟。
3. `StreamExecCalc` 按照 SELECT 列表排列输出，把窗口起点放在服务名之后。
4. `StreamExecSink` 将结果写入 `metric_summary`。

水位线落后已见最大事件时间 5 秒。示例中两条时间戳同为 59,999 的请求分别在窗口关闭前后到达。第一条参与聚合，第二条计入迟到记录。输入结束时，最终水位线会关闭剩余窗口。

[端到端测试](tests/walkthroughs_e2e.rs) 提供更多可直接复用的输入、预期结果、Schema 和计划断言。
