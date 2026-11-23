-- 题8 用 NTILE(5) 给 R/F/M 打分（RFM 的标准实现）
WITH base AS (
    SELECT user_id,
           DATEDIFF(DATE '2026-03-31', MAX(order_date)) AS recency,
           COUNT(DISTINCT order_id)                     AS frequency,
           SUM(amount)                                  AS monetary
    FROM dwd_order_detail
    GROUP BY user_id
),
scored AS (
    SELECT user_id, recency, frequency, monetary,
           -- R 越小越好，所以倒序打分
           NTILE(5) OVER (ORDER BY recency DESC)   AS r_score,
           NTILE(5) OVER (ORDER BY frequency)      AS f_score,
           NTILE(5) OVER (ORDER BY monetary)       AS m_score
    FROM base
)
SELECT r_score, f_score, m_score, COUNT(*) AS users
FROM scored
GROUP BY r_score, f_score, m_score
ORDER BY m_score DESC, f_score DESC
LIMIT 10;
