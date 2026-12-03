# 踩坑记录

> 以下问题在日志入仓与查询过程中真实遇到过；描述已脱敏，不包含内部表名或业务数据。

## 1. JSON 双重编码，`LIKE` 匹配不到

某些字段在原始消息里是“JSON 字符串套 JSON 字符串”，例如 `attributes` 本身是一个转义后的字符串。

- `LIKE '%"algName":"X"%'` 可能匹配 0 条，因为原文里是 `\"algName\":\"X\"`；
- 直接写三层路径 `$.a.b.c` 也可能退化成全命中。

**做法**：先取外层字符串，再对结果做一次 JSON 解析：

```sql
json_extract_string(get_json_string(raw_msg, '$.attributes'), '$.category')
```

## 2. 平台 Sink 的列清单可能只取 Source schema

某类平台型 Flink Sink 会根据 Source 表定义推断写入列；写在 `SELECT` 里的派生表达式可能被整个丢弃，Doris 侧对应列静默写 NULL。

**做法**：

- 把派生列写进 Source 表定义（计算列），`SELECT` 只做直通；
- 上线后检查 Stream Load 请求头里的 `columns=` 是否包含全部目标列；
- 不要只看 `COUNT(*)` 在涨就认为字段都写进去了，查一下各列的非空率。

## 3. 动态分区不一定补历史

`dynamic_partition.start` 只控制未来保留范围；如果没开 `create_history_partition`，首次写入历史日期会失败或落到空分区。

**做法**：建表时显式开启历史分区，或先 `ALTER TABLE ... ADD PARTITION`。

## 4. `COUNT_ON_INDEX` 不等于倒排索引生效

`EXPLAIN` 里的 `pushAggOp=COUNT_ON_INDEX` 只是 COUNT 下推；未建索引的列也可能出现。它不能证明倒排索引被使用。

**做法**：用同条件、未建索引的列做对照组，或看 Query Profile 的实际扫描量 / 索引过滤行数。

## 5. `information_schema` 看不到外部表

Hive 外表 / 外部 catalog 的表不一定会出现在 `information_schema.tables` 里；查不到不代表表不存在。

**做法**：用 `SHOW TABLES` 或直接 `SELECT count(1) FROM db.table` 验证。

## 6. 超长 VARCHAR 不适合做分桶键

`DISTRIBUTED BY HASH(超长 VARCHAR)` 可能直接报错或导致桶倾斜。

**做法**：用短 ID / 哈希值 / `RANDOM` 分桶，按查询形态选择。

## 7. 共享集群的单次耗时不可当 SLA

排队、缓存、并发都会影响结果；同一 SQL 的耗时可能相差 10 倍以上。

**做法**：预热后重复跑，记录最小值 / 中位数 / 最大值，同时记录扫描量与内存；不要用一次结果做容量结论。

## 8. 持续写入会让查询变慢

实时表持续产生小批次导入和 tablet 版本，查询时需要合并版本；同样的数据量，实时表可能比静态副本慢很多。

**做法**：观察 `SHOW TABLETS` 的版本数、compaction 状态、Kafka lag 和导入批次；不要只用静态副本的 benchmark 推断线上表现。

## 9. 时间戳单位与 `date_hour` 语义

- 原始时间戳可能是秒、毫秒或微秒，必须先确认单位；
- 聚合表的 `date_hour` 往往是“聚合组最后一次行为”的小时，不是严格事件小时，按小时下钻时要用明细的 `event_time`。

## 10. 整串 JSON 查询的代价是线性放大的

把整条 JSON 存一列、查询时解析，看起来省了建模成本，但每次查询都要全表解析；数据量越大越明显。

**做法**：写入前拆出常用字段；确实需要原文追溯时，把原文单独存一列并控制保留期，不要在查询路径上反复解析。
