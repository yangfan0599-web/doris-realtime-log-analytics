-- Doris 3.1.x 参考 DDL（脱敏示例）
-- 单机试跑把 replication_num 改为 1；生产按副本策略调整。
-- 表名、字段名、业务含义均为合成。

CREATE DATABASE IF NOT EXISTS log_analytics;

-- ---------------------------------------------------------------------------
-- 明细表：一行 = 一次曝光，行为是这一行上的 0/1 标记
-- 设计要点：
--   1. 写入前把嵌套 JSON 拆成独立列，避免查询时反复解析；
--   2. 按天分区，控制扫描范围；
--   3. 按 item_id 分桶，兼顾内容点查与聚合；
--   4. 常用过滤字段建倒排索引。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS log_analytics.dwd_user_behavior_log_di (
    dt                DATE          NOT NULL COMMENT '事件日期，分区键',
    event_id          VARCHAR(64)   NOT NULL COMMENT '事件唯一 ID',
    user_id           BIGINT        NOT NULL COMMENT '用户 ID，可转 bitmap',
    item_id           VARCHAR(128)  NOT NULL COMMENT '内容 / 商品 / 页面 ID',
    item_type         VARCHAR(32)   NOT NULL COMMENT '内容类型',
    scene             VARCHAR(64)   NOT NULL COMMENT '场景',
    platform          TINYINT       NOT NULL COMMENT '1 Android / 2 iOS / 3 H5',
    app_version       VARCHAR(32)   NOT NULL COMMENT '客户端版本',
    rec_id            VARCHAR(64)   NULL     COMMENT '推荐请求 ID，列表页可能为空',
    pos               INT           NULL     COMMENT '坑位',
    flow_name         VARCHAR(128)  NULL     COMMENT '召回 / 流量来源',
    alg_name          VARCHAR(128)  NULL     COMMENT '算法名称，写前从 JSON 拆出',
    event_time        DATETIME      NOT NULL COMMENT '事件时间',
    date_hour         VARCHAR(16)   NULL     COMMENT '聚合组最后行为小时，如 2026-12-01_14',
    exposed_count     TINYINT       NULL     COMMENT '曝光标记 0/1',
    click_count       TINYINT       NULL     COMMENT '点击标记 0/1',
    like_count        TINYINT       NULL     COMMENT '点赞标记 0/1',
    comment_count     TINYINT       NULL     COMMENT '评论标记 0/1',
    collect_count     TINYINT       NULL     COMMENT '收藏标记 0/1',
    share_count       TINYINT       NULL     COMMENT '分享标记 0/1',
    follow_count      TINYINT       NULL     COMMENT '关注标记 0/1',
    play_count        TINYINT       NULL     COMMENT '播放标记 0/1',
    stay_count        TINYINT       NULL     COMMENT '停留标记 0/1',
    neg_action_count  TINYINT       NULL     COMMENT '负反馈标记 0/1',
    cost_time         BIGINT        NULL     COMMENT '有效行为时长，单位按上游定义',
    INDEX idx_scene (`scene`) USING INVERTED COMMENT '场景过滤',
    INDEX idx_item (`item_id`) USING INVERTED COMMENT '内容点查',
    INDEX idx_user (`user_id`) USING INVERTED COMMENT '用户点查',
    INDEX idx_alg (`alg_name`) USING INVERTED COMMENT '算法过滤'
)
ENGINE = OLAP
DUPLICATE KEY(dt, event_id)
PARTITION BY RANGE(`dt`) ()
DISTRIBUTED BY HASH(`item_id`) BUCKETS 16
PROPERTIES (
    "replication_num" = "1",
    "compression" = "ZSTD",
    "storage_format" = "V2",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-7",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "16",
    "dynamic_partition.create_history_partition" = "true"
);

-- ---------------------------------------------------------------------------
-- 候选预聚合表：只在明细基线证明有收益后建设
-- 聚合键覆盖报表最常用的过滤维度；UV 用 BITMAP，避免把日 UV 相加。
-- 写入方式示例：
--   INSERT INTO dws_traffic_daily_agg
--   SELECT dt, scene, platform, app_version, item_type,
--          SUM(exposed_count), SUM(click_count), SUM(cost_time),
--          SUM(neg_action_count),
--          BITMAP_UNION(TO_BITMAP(user_id)),
--          BITMAP_UNION(IF(click_count > 0, TO_BITMAP(user_id), NULL))
--   FROM dwd_user_behavior_log_di
--   WHERE dt = '2026-12-01'
--   GROUP BY dt, scene, platform, app_version, item_type;
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS log_analytics.dws_traffic_daily_agg (
    dt                DATE          NOT NULL,
    scene             VARCHAR(64)   NOT NULL,
    platform          TINYINT       NOT NULL,
    app_version       VARCHAR(32)   NOT NULL,
    item_type         VARCHAR(32)   NOT NULL,
    exposed_count     BIGINT        SUM,
    click_count       BIGINT        SUM,
    cost_time         BIGINT        SUM,
    neg_action_count  BIGINT        SUM,
    exp_uv            BITMAP        BITMAP_UNION,
    click_uv          BITMAP        BITMAP_UNION
)
ENGINE = OLAP
AGGREGATE KEY(dt, scene, platform, app_version, item_type)
PARTITION BY RANGE(`dt`) ()
DISTRIBUTED BY HASH(`scene`) BUCKETS 8
PROPERTIES (
    "replication_num" = "1",
    "compression" = "ZSTD",
    "storage_format" = "V2",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-7",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "8",
    "dynamic_partition.create_history_partition" = "true"
);
