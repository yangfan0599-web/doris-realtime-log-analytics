-- 流量大盘常用查询（脱敏示例）
-- 约定：
--   * 明细表一行 = 一次曝光；曝光/点击是这一行上的 0/1 标记；
--   * 指标 = 对标记列求和；CTR = 点击 / 曝光；
--   * 多日 UV 不能把每日 UV 相加，必须跨分区 COUNT(DISTINCT) 或走 bitmap。

-- Q1 单日总览：曝光、点击、UV、CTR
SELECT
    SUM(exposed_count)                                              AS exposed_pv,
    SUM(click_count)                                                AS click_pv,
    COUNT(DISTINCT user_id)                                         AS uv,
    SUM(click_count) * 1.0 / NULLIF(SUM(exposed_count), 0)          AS ctr
FROM log_analytics.dwd_user_behavior_log_di
WHERE dt = '2026-12-01';

-- Q2 近 7 天趋势：注意跨分区扫描
SELECT
    dt,
    SUM(exposed_count)                                              AS exposed_pv,
    SUM(click_count)                                                AS click_pv,
    COUNT(DISTINCT user_id)                                         AS uv,
    SUM(click_count) * 1.0 / NULLIF(SUM(exposed_count), 0)          AS ctr
FROM log_analytics.dwd_user_behavior_log_di
WHERE dt >= '2026-11-25' AND dt <= '2026-12-01'
GROUP BY dt
ORDER BY dt;

-- Q3 场景 × 端：多维拆分
SELECT
    scene,
    platform,
    SUM(exposed_count)                                              AS exposed_pv,
    SUM(click_count)                                                AS click_pv,
    COUNT(DISTINCT user_id)                                         AS uv,
    SUM(click_count) * 1.0 / NULLIF(SUM(exposed_count), 0)          AS ctr
FROM log_analytics.dwd_user_behavior_log_di
WHERE dt = '2026-12-01'
GROUP BY scene, platform
ORDER BY exposed_pv DESC
LIMIT 50;

-- Q4 近 7 天去重 UV：不能把 7 个日 UV 相加
SELECT
    COUNT(DISTINCT user_id)                                         AS uv_7d
FROM log_analytics.dwd_user_behavior_log_di
WHERE dt >= '2026-11-25' AND dt <= '2026-12-01';

-- Q5 单场景 Top 内容
SELECT
    item_id,
    SUM(exposed_count)                                              AS exposed_pv,
    SUM(click_count)                                                AS click_pv,
    SUM(click_count) * 1.0 / NULLIF(SUM(exposed_count), 0)          AS ctr
FROM log_analytics.dwd_user_behavior_log_di
WHERE dt = '2026-12-01' AND scene = 'feed_rec'
GROUP BY item_id
ORDER BY exposed_pv DESC
LIMIT 20;

-- Q6 小时曲线：明细表按事件时间取小时；
-- 若走预聚合表的 date_hour，注意它是“聚合组最后一次行为”的小时，不是严格事件小时。
SELECT
    DATE_FORMAT(event_time, '%Y-%m-%d %H:00:00')                    AS hour_bucket,
    SUM(exposed_count)                                              AS exposed_pv,
    SUM(click_count)                                                AS click_pv
FROM log_analytics.dwd_user_behavior_log_di
WHERE dt = '2026-12-01'
GROUP BY DATE_FORMAT(event_time, '%Y-%m-%d %H:00:00')
ORDER BY hour_bucket;

-- Q7 单用户明细抽查：依赖 user_id 倒排索引 / 分区裁剪
SELECT
    event_time, scene, item_id, item_type, flow_name,
    exposed_count, click_count, cost_time
FROM log_analytics.dwd_user_behavior_log_di
WHERE dt = '2026-12-01' AND user_id = 10001
ORDER BY event_time
LIMIT 200;

-- Q8 预聚合表查询（仅在确认建设后使用）
SELECT
    scene,
    SUM(exposed_count)                                              AS exposed_pv,
    SUM(click_count)                                                AS click_pv,
    BITMAP_UNION_COUNT(exp_uv)                                      AS exp_uv,
    BITMAP_UNION_COUNT(click_uv)                                    AS click_uv
FROM log_analytics.dws_traffic_daily_agg
WHERE dt = '2026-12-01'
GROUP BY scene
ORDER BY exposed_pv DESC;
