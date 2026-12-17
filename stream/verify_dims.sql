-- 实时维表 CDC 复核（在 MySQL 侧执行）
-- 用法：docker exec -i mysql8 mysql --default-character-set=utf8mb4 -uroot -p123456 < stream/verify_dims.sql
-- 对比对象：demo_db（CDC 源 / binlog 产生方） ↔ rt_dw（Flink CDC + JDBC sink 落库）
-- 预期：三表行数 20,000 / 200 / 6；主键去重后同值；缺行/多行/列值不一致全部为 0；
--       内容指纹两侧完全相同。
--
-- 说明：
--   1. 源表与目标表列、类型完全一致（price 均为 DECIMAL(10,2)，gender 均为 CHAR(1)），
--      所以可以直接逐列用 <=> 做 NULL 安全比较，不存在浮点/格式转换口径差。
--   2. 一定要带 --default-character-set=utf8mb4：docker exec 下 mysql 客户端默认字符集
--      可能不是 utf8mb4，会把中文显示成 ??；手工 UPDATE 中文时更会把字面量按 latin1 转坏。
--      下面的 CRC32 指纹在服务端计算，不受客户端字符集影响。

-- ---------------------------------------------------------------------------
-- 1) 行数 & 主键（期望：20000/20000/1/20000；200/200/1/200；6/6/1/6，各两行）
-- ---------------------------------------------------------------------------
SELECT 'demo_db.ods_users' AS object, COUNT(*) AS rows_cnt, COUNT(DISTINCT user_id) AS pk_cnt,
       MIN(user_id) AS min_pk, MAX(user_id) AS max_pk FROM demo_db.ods_users
UNION ALL
SELECT 'rt_dw.ods_users', COUNT(*), COUNT(DISTINCT user_id), MIN(user_id), MAX(user_id) FROM rt_dw.ods_users
UNION ALL
SELECT 'demo_db.ods_products', COUNT(*), COUNT(DISTINCT product_id), MIN(product_id), MAX(product_id) FROM demo_db.ods_products
UNION ALL
SELECT 'rt_dw.ods_products', COUNT(*), COUNT(DISTINCT product_id), MIN(product_id), MAX(product_id) FROM rt_dw.ods_products
UNION ALL
SELECT 'demo_db.ods_region', COUNT(*), COUNT(DISTINCT region_id), MIN(region_id), MAX(region_id) FROM demo_db.ods_region
UNION ALL
SELECT 'rt_dw.ods_region', COUNT(*), COUNT(DISTINCT region_id), MIN(region_id), MAX(region_id) FROM rt_dw.ods_region;

-- ---------------------------------------------------------------------------
-- 2) 逐行逐列差异（期望：每张表 3 个 diff 全为 0）
--    only_in_demo_db：源有、rt_dw 没有（漏同步）
--    only_in_rt_dw  ：rt_dw 多出来的行（未同步删除 / 重复）
--    value_diff     ：主键对得上但任一列值不同（增量没追上 / 映射错列）
-- ---------------------------------------------------------------------------
SELECT 'ods_users' AS table_name,
       (SELECT COUNT(*) FROM demo_db.ods_users s
          LEFT JOIN rt_dw.ods_users r ON s.user_id = r.user_id
         WHERE r.user_id IS NULL) AS only_in_demo_db,
       (SELECT COUNT(*) FROM rt_dw.ods_users r
          LEFT JOIN demo_db.ods_users s ON s.user_id = r.user_id
         WHERE s.user_id IS NULL) AS only_in_rt_dw,
       (SELECT COUNT(*) FROM demo_db.ods_users s
          JOIN rt_dw.ods_users r ON s.user_id = r.user_id
         WHERE NOT (s.user_name <=> r.user_name
                    AND s.gender <=> r.gender
                    AND s.age <=> r.age
                    AND s.region_id <=> r.region_id
                    AND s.reg_date <=> r.reg_date)) AS value_diff
UNION ALL
SELECT 'ods_products',
       (SELECT COUNT(*) FROM demo_db.ods_products s
          LEFT JOIN rt_dw.ods_products r ON s.product_id = r.product_id
         WHERE r.product_id IS NULL),
       (SELECT COUNT(*) FROM rt_dw.ods_products r
          LEFT JOIN demo_db.ods_products s ON s.product_id = r.product_id
         WHERE s.product_id IS NULL),
       (SELECT COUNT(*) FROM demo_db.ods_products s
          JOIN rt_dw.ods_products r ON s.product_id = r.product_id
         WHERE NOT (s.product_name <=> r.product_name
                    AND s.category <=> r.category
                    AND s.price <=> r.price))
UNION ALL
SELECT 'ods_region',
       (SELECT COUNT(*) FROM demo_db.ods_region s
          LEFT JOIN rt_dw.ods_region r ON s.region_id = r.region_id
         WHERE r.region_id IS NULL),
       (SELECT COUNT(*) FROM rt_dw.ods_region r
          LEFT JOIN demo_db.ods_region s ON s.region_id = r.region_id
         WHERE s.region_id IS NULL),
       (SELECT COUNT(*) FROM demo_db.ods_region s
          JOIN rt_dw.ods_region r ON s.region_id = r.region_id
         WHERE NOT (s.region_name <=> r.region_name));

-- ---------------------------------------------------------------------------
-- 3) 内容指纹（期望：每张表两侧 digest 相同）
--    SUM(CRC32(整行拼接)) 与行序无关，任何一行任一列不同都会让指纹变化，作为第 2 步的交叉校验。
-- ---------------------------------------------------------------------------
SELECT 'ods_users' AS table_name,
       (SELECT CONCAT(COUNT(*), '|', COALESCE(SUM(CRC32(CONCAT_WS('#', user_id, user_name, gender, age, region_id, reg_date))), 0))
          FROM demo_db.ods_users) AS demo_db_digest,
       (SELECT CONCAT(COUNT(*), '|', COALESCE(SUM(CRC32(CONCAT_WS('#', user_id, user_name, gender, age, region_id, reg_date))), 0))
          FROM rt_dw.ods_users) AS rt_dw_digest
UNION ALL
SELECT 'ods_products',
       (SELECT CONCAT(COUNT(*), '|', COALESCE(SUM(CRC32(CONCAT_WS('#', product_id, product_name, category, price))), 0))
          FROM demo_db.ods_products),
       (SELECT CONCAT(COUNT(*), '|', COALESCE(SUM(CRC32(CONCAT_WS('#', product_id, product_name, category, price))), 0))
          FROM rt_dw.ods_products)
UNION ALL
SELECT 'ods_region',
       (SELECT CONCAT(COUNT(*), '|', COALESCE(SUM(CRC32(CONCAT_WS('#', region_id, region_name))), 0))
          FROM demo_db.ods_region),
       (SELECT CONCAT(COUNT(*), '|', COALESCE(SUM(CRC32(CONCAT_WS('#', region_id, region_name))), 0))
          FROM rt_dw.ods_region);

-- ---------------------------------------------------------------------------
-- 4) 增量验证（手工执行，无害、可还原；改完等待 1~2 个 checkpoint 即 5~10 秒后重跑本文件）
--    原值：user_id=1 的 age=19；product_id=1 的 price=4805.76；region_id=1 的 region_name='华东'
--    注意：手工 UPDATE 含中文字面量时，客户端同样要带 --default-character-set=utf8mb4。
--   UPDATE demo_db.ods_users    SET age = 41 WHERE user_id = 1;
--   UPDATE demo_db.ods_products SET price = 5000.00 WHERE product_id = 1;
--   UPDATE demo_db.ods_region   SET region_name = '华东测试' WHERE region_id = 1;
--   -- 此时第 2 步的 value_diff 应全为 0（说明三路增量都同步到了 rt_dw），
--   -- 另可直接查 rt_dw 看到新值；再改回原值并复核 diff 全 0：
--   UPDATE demo_db.ods_users    SET age = 19 WHERE user_id = 1;
--   UPDATE demo_db.ods_products SET price = 4805.76 WHERE product_id = 1;
--   UPDATE demo_db.ods_region   SET region_name = '华东' WHERE region_id = 1;
-- ---------------------------------------------------------------------------
