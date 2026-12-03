-- Kafka → Flink SQL → Doris 参考作业（脱敏示例）
-- 说明：
--   1. 这是通用 Flink SQL 写法；不同平台的 Sink 参数、列推断行为可能不同。
--   2. 如果平台根据 Source schema 推断写入列，务必确认计算列/派生列真的进入
--      Stream Load 的 columns 清单，否则可能被静默写成 NULL。
--   3. 所有地址、账号均为占位符，请替换为本地环境。

CREATE TABLE kafka_behavior_log (
    raw_msg     STRING,
    kafka_time  TIMESTAMP(3) METADATA FROM 'timestamp',
    WATERMARK FOR kafka_time AS kafka_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'user_behavior_log',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'log-analytics-demo',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'raw'
);

-- 第一层：从原始 JSON 拆出字段。
-- 若某字段是双重编码（例如 attributes 本身是 JSON 字符串），
-- 需要先取外层字符串，再对结果做一次 JSON_VALUE，不能直接写三层路径。
CREATE TEMPORARY VIEW parsed AS
SELECT
    CAST(JSON_VALUE(raw_msg, '$.eventId') AS STRING)                    AS event_id,
    CAST(JSON_VALUE(raw_msg, '$.userId') AS BIGINT)                     AS user_id,
    CAST(JSON_VALUE(raw_msg, '$.itemId') AS STRING)                     AS item_id,
    CAST(JSON_VALUE(raw_msg, '$.itemType') AS STRING)                   AS item_type,
    CAST(JSON_VALUE(raw_msg, '$.scene') AS STRING)                      AS scene,
    CAST(JSON_VALUE(raw_msg, '$.platform') AS INT)                      AS platform,
    CAST(JSON_VALUE(raw_msg, '$.appVersion') AS STRING)                 AS app_version,
    CAST(JSON_VALUE(raw_msg, '$.recId') AS STRING)                      AS rec_id,
    CAST(JSON_VALUE(raw_msg, '$.pos') AS INT)                           AS pos,
    CAST(JSON_VALUE(raw_msg, '$.flowName') AS STRING)                   AS flow_name,
    CAST(JSON_VALUE(raw_msg, '$.algName') AS STRING)                    AS alg_name,
    TO_TIMESTAMP(FROM_UNIXTIME(
        CAST(JSON_VALUE(raw_msg, '$.timestamp') AS BIGINT) / 1000
    ))                                                                  AS event_time,
    CAST(JSON_VALUE(raw_msg, '$.attributes.category') AS STRING)        AS category,
    CAST(JSON_VALUE(raw_msg, '$.actions.exposed') AS INT)               AS exposed_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.click') AS INT)                 AS click_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.like') AS INT)                  AS like_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.comment') AS INT)               AS comment_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.collect') AS INT)               AS collect_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.share') AS INT)                 AS share_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.follow') AS INT)                AS follow_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.play') AS INT)                  AS play_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.stay') AS INT)                  AS stay_count,
    CAST(JSON_VALUE(raw_msg, '$.actions.negative') AS INT)              AS neg_action_count,
    CAST(JSON_VALUE(raw_msg, '$.costTime') AS BIGINT)                   AS cost_time
FROM kafka_behavior_log;

-- 第二层：统一口径、补齐分区列、过滤无效事件。
CREATE TEMPORARY VIEW normalized AS
SELECT
    CAST(DATE_FORMAT(event_time, 'yyyy-MM-dd') AS DATE)                AS dt,
    DATE_FORMAT(event_time, 'yyyy-MM-dd_HH')                            AS date_hour,
    event_id,
    user_id,
    item_id,
    COALESCE(item_type, '__NULL__')                                     AS item_type,
    COALESCE(scene, '__NULL__')                                         AS scene,
    COALESCE(platform, 0)                                               AS platform,
    COALESCE(app_version, '__NULL__')                                   AS app_version,
    rec_id,
    pos,
    flow_name,
    alg_name,
    event_time,
    exposed_count,
    click_count,
    like_count,
    comment_count,
    collect_count,
    share_count,
    follow_count,
    play_count,
    stay_count,
    neg_action_count,
    cost_time
FROM parsed
WHERE event_id IS NOT NULL
  AND user_id IS NOT NULL
  AND user_id > 0
  AND event_time IS NOT NULL
  AND scene IS NOT NULL
  AND scene <> 'UNKNOWN';

CREATE TABLE doris_behavior_sink (
    dt                DATE,
    event_id          STRING,
    user_id           BIGINT,
    item_id           STRING,
    item_type         STRING,
    scene             STRING,
    platform          INT,
    app_version       STRING,
    rec_id            STRING,
    pos               INT,
    flow_name         STRING,
    alg_name          STRING,
    event_time        TIMESTAMP(3),
    date_hour         STRING,
    exposed_count     INT,
    click_count       INT,
    like_count        INT,
    comment_count     INT,
    collect_count     INT,
    share_count       INT,
    follow_count      INT,
    play_count        INT,
    stay_count        INT,
    neg_action_count  INT,
    cost_time         BIGINT
) WITH (
    'connector' = 'doris',
    'fenodes' = '127.0.0.1:8030',
    'table.identifier' = 'log_analytics.dwd_user_behavior_log_di',
    'username' = 'demo',
    'password' = 'demo',
    'sink.properties.format' = 'json',
    'sink.properties.read_json_by_line' = 'true',
    'sink.enable-2pc' = 'true',
    'sink.batch.size' = '100000',
    'sink.batch.interval' = '30s'
);

INSERT INTO doris_behavior_sink
SELECT
    dt,
    event_id,
    user_id,
    item_id,
    item_type,
    scene,
    platform,
    app_version,
    rec_id,
    pos,
    flow_name,
    alg_name,
    event_time,
    date_hour,
    exposed_count,
    click_count,
    like_count,
    comment_count,
    collect_count,
    share_count,
    follow_count,
    play_count,
    stay_count,
    neg_action_count,
    cost_time
FROM normalized;
