# Doris 实时日志分析案例

> 把用户行为日志明细写入 Doris，把“要什么数据”从接入阶段推迟到查询阶段。
>
> 这是一个**脱敏案例库**：业务名、表名、数据均为合成，不包含任何公司内部代码、数据或内网地址。

## 背景

原有监控链路通常在接入阶段完成两件事：按固定规则过滤、按预设维度聚合。它适合“指标事先定好”的监控，但不适合临时分析：

- 想按一个新维度拆分，就要先改接入配置，历史数据补不回来；
- 只有聚合结果，没有明细，无法去重统计 UV，也无法回到单条记录排查；
- 过滤规则写死在链路中段，过严会丢数据，过松会增加下游负担。

这个案例把行为日志的**明细**完整写入 Doris，让过滤条件、维度和统计口径都在查询时用 SQL 决定；原监控链路保持不变。

## 方案

```mermaid
flowchart LR
    A[Kafka 行为日志] --> B[Flink 解析 / 拆列 / 过滤]
    B --> C[Doris 明细表<br/>按天分区 + 分桶 + 倒排索引]
    C --> D[SQL 自助查询 / BI]
    C --> E[候选预聚合表<br/>按收益评估后建设]
    E --> D
```

- **接入**：Kafka → Flink → Doris，复用现有组件；
- **存储**：明细表按天分区、按内容 ID 分桶，常用过滤字段建倒排索引；
- **查询**：数据组通过 SQL 自助查询；预聚合表只作为候选，先用明细基线证明收益再决定是否建设。

## 关键结论

| 问题 | 做法 | 观察 |
|---|---|---|
| 整串 JSON 存一列，查询时再解析 | 写入前拆成独立列 | 111 万行整串解析约 14s；同一过滤条件拆列查询 0.1s，原文解析 0.7s（小数据量，方向性证据） |
| 日志量大，单分区过大 | 按天分区 + 16 桶 + ZSTD | 按日均 50 亿行设计基线估算，7 天 3 副本约 10.5TB（按 100B/行假设，需实测校准） |
| 报表聚合慢 | 4 桶 vs 16 桶对照 | 静态副本单次测试：报表查询 115.9s→22.2s，单场景汇总 25.3s→2.7s |
| 明细 vs 预聚合 | 先建明细、测基线，再按收益决定 | 预聚合表只提供候选 DDL，不作为默认交付 |

> 上述耗时来自合成数据与静态副本的单次测试，受缓存、共享集群排队和数据分布影响，**不是 SLA**；生产参数需要按真实数据重新校准。

## 目录

```text
sql/
  01_ddl.sql            # 明细表 + 候选预聚合表
  02_flink_job.sql      # Kafka → Flink → Doris 参考作业
  03_queries.sql        # 流量大盘常用查询
scripts/
  generate_synthetic_data.py   # 生成合成 JSONL 事件
docs/
  design.md             # 表模型、分区/分桶/索引与容量设计
  benchmark.md          # 测试方法、结果与读数注意事项
  lessons.md            # 踩坑记录
```

## 快速开始

### 1. 生成合成数据

```powershell
python -m venv .venv
.venv\Scripts\activate          # macOS/Linux: source .venv/bin/activate
python scripts\generate_synthetic_data.py --rows 200000 --days 7 --out data\events.jsonl
```

### 2. 建表

在 Doris（3.1.x）中执行：

```sql
SOURCE sql/01_ddl.sql;
```

单机试跑时把 `replication_num` 改为 `1`；生产环境再按副本策略调整。

### 3. 导入

任选一种：

- **Stream Load**（JSONL，一行一个事件）：

```bash
curl --location-trusted -u <user>:<password> \
  -H "format: json" \
  -H "read_json_by_line: true" \
  -H "columns: dt,event_id,user_id,item_id,item_type,scene,platform,app_version,rec_id,pos,flow_name,alg_name,event_time,date_hour,exposed_count,click_count,like_count,comment_count,collect_count,share_count,follow_count,play_count,stay_count,neg_action_count,cost_time" \
  -T data/events.jsonl \
  http://127.0.0.1:8030/api/log_analytics/dwd_user_behavior_log_di/_stream_load
```

- **Flink SQL**：参考 `sql/02_flink_job.sql`，把 source/sink 地址替换为本地环境。

### 4. 查询

```sql
SOURCE sql/03_queries.sql;
```

## 边界

- 这是**设计与基准案例**，不是一键启动的完整环境；需要自备 Doris 与 Flink。
- 所有业务名、表名、字段值和数据均为合成，不代表任何真实业务。
- 性能数字来自一次性测试，不能直接作为生产容量或 SLA 承诺。
- 预聚合、Bitmap UV、倒排索引命中情况都需要在真实数据上重新验证。

## License

MIT
