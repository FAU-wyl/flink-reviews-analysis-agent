-- ============================================================
-- 电商评论实时分类与情感分析 Demo - MySQL 建表 DDL、授权与种子数据
-- ============================================================

-- 1. 创建数据库
CREATE DATABASE IF NOT EXISTS ecommerce_demo
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_unicode_ci;

USE ecommerce_demo;

-- ------------------------------------------------------------
-- 2. 电商评论源表（binlog 实时读取）
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ecommerce_demo.ecommerce_comments (
  comment_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  product_id BIGINT NOT NULL COMMENT '关联商品ID',
  user_name VARCHAR(50) NOT NULL COMMENT '评论用户名',
  comment_text TEXT NOT NULL COMMENT '评论内容',
  rating INT DEFAULT 0 COMMENT '用户评分1-5',
  order_id VARCHAR(64) COMMENT '订单编号',
  created_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '评论创建时间',
  INDEX idx_product_id (product_id),
  INDEX idx_created_time (created_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='电商评论表';

-- ------------------------------------------------------------
-- 3. 分类标签维表（动态话题分类配置）
-- ------------------------------------------------------------
-- label_group 分为三大类：
--   topic:     话题分类（产品质量、物流配送等，Agent 运行时动态读取 is_active=1）
--   sentiment: 情感分类（好评、中评、差评）
--   quality:   质量分类（优质、一般、劣质）
CREATE TABLE IF NOT EXISTS ecommerce_demo.category_labels (
  label_id INT AUTO_INCREMENT PRIMARY KEY,
  label_name VARCHAR(50) NOT NULL COMMENT '标签名称',
  label_group VARCHAR(50) NOT NULL COMMENT '标签分组：sentiment/topic/quality',
  description VARCHAR(200) COMMENT '标签描述',
  is_active TINYINT DEFAULT 1 COMMENT '是否启用：1-启用，0-禁用',
  UNIQUE KEY uk_label_name (label_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='分类标签维表';

-- ------------------------------------------------------------
-- 4. 商品信息维表（补充商品名称、品类等上下文）
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ecommerce_demo.products (
  product_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  product_name VARCHAR(200) NOT NULL COMMENT '商品名称',
  category VARCHAR(50) NOT NULL COMMENT '商品大类：电子产品/服装/家居/美妆/食品',
  sub_category VARCHAR(50) COMMENT '商品子类',
  brand VARCHAR(100) COMMENT '品牌',
  price DECIMAL(10,2) COMMENT '价格'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='商品信息表';

-- ------------------------------------------------------------
-- 5. AI 分析结果表（维表补充 + 最终分类与情感标签）
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ecommerce_demo.comment_analysis_result (
  comment_id BIGINT PRIMARY KEY COMMENT '评论ID，关联源表',
  product_id BIGINT COMMENT '商品ID',
  product_name VARCHAR(200) COMMENT '商品名称（维表补充）',
  category VARCHAR(50) COMMENT '商品大类（维表补充）',
  user_name VARCHAR(50) COMMENT '评论用户名',
  comment_text TEXT COMMENT '评论内容',
  rating INT COMMENT '用户评分1-5',
  topic_category VARCHAR(50) COMMENT '话题分类：产品质量/物流配送/客服服务/性价比/包装外观',
  topic_confidence DOUBLE COMMENT '分类置信度',
  sentiment_score DOUBLE COMMENT '情感分数：-1.0到1.0',
  sentiment_label VARCHAR(20) COMMENT '情感标签：positive/negative/neutral',
  sentiment_confidence DOUBLE COMMENT '情感置信度',
  processing_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '处理时间',
  INDEX idx_topic (topic_category),
  INDEX idx_sentiment (sentiment_label),
  INDEX idx_processing_time (processing_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='AI分析结果表-完整版';

-- ------------------------------------------------------------
-- 6. 最小权限授权（按实际账户 Host 调整 '%'，需 root 执行）
-- ------------------------------------------------------------
GRANT SELECT ON ecommerce_demo.* TO 'flink-agent'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ecommerce_demo.comment_analysis_result TO 'flink-agent'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink-agent'@'%';
FLUSH PRIVILEGES;

-- ============================================================
-- 7. 种子数据
-- ============================================================

-- 7.1 商品数据（18条，覆盖电子产品、服装、家居、美妆、食品）
INSERT IGNORE INTO ecommerce_demo.products (product_id, product_name, category, sub_category, brand, price) VALUES
(1,  '品牌A 旗舰手机',                  '电子产品', '手机',     '品牌A',   6999.00),
(2,  '品牌B 轻薄笔记本',                '电子产品', '电脑',     '品牌B',   8999.00),
(3,  '品牌C 无线降噪耳机',              '电子产品', '耳机',     '品牌C',   2499.00),
(4,  '品牌D 性价比手机',                '电子产品', '手机',     '品牌D',   1499.00),
(5,  '品牌B 平板电脑',                  '电子产品', '平板',     '品牌B',   4799.00),
(6,  '品牌E 凉感T恤',                   '服装',     'T恤',     '品牌E',    99.00),
(7,  '品牌F 气垫运动鞋',                '服装',     '运动鞋',   '品牌F',    899.00),
(8,  '品牌G 极寒系列羽绒服',            '服装',     '羽绒服',   '品牌G',   1299.00),
(9,  '品牌H 经典牛仔裤',                '服装',     '牛仔裤',   '品牌H',    599.00),
(10, '品牌I 无线吸尘器',                '家居',     '吸尘器',   '品牌I',   4990.00),
(11, '品牌D 空气净化器',                '家居',     '净化器',   '品牌D',   1499.00),
(12, '品牌K 书架',                      '家居',     '家具',     '品牌K',    399.00),
(13, '品牌L 电动牙刷',                  '家居',     '个人护理', '品牌L',    399.00),
(14, '品牌M 精华液 230ml',              '美妆',     '精华',     '品牌M',   1590.00),
(15, '品牌N 精华肌底液',                '美妆',     '精华',     '品牌N',    980.00),
(16, '品牌O 动物眼影盘',                '美妆',     '眼影',     '品牌O',     79.00),
(17, '品牌P 坚果礼盒 1.5kg',            '食品',     '坚果',     '品牌P',     99.00),
(18, '品牌Q 天然矿泉水 550ml×24瓶',     '食品',     '饮用水',   '品牌Q',     42.00);

-- 7.2 分类标签数据
INSERT IGNORE INTO ecommerce_demo.category_labels (label_id, label_name, label_group, description, is_active) VALUES
(1,  '产品质量', 'topic',     '评论内容涉及商品本身的质量、性能、做工等', 1),
(2,  '物流配送', 'topic',     '评论内容涉及发货速度、配送时效、物流体验等', 1),
(3,  '客服服务', 'topic',     '评论内容涉及售前售后客服沟通、退换货处理等', 1),
(4,  '性价比',   'topic',     '评论内容涉及价格是否合理、是否值得购买等', 1),
(5,  '包装外观', 'topic',     '评论内容涉及商品包装、外观设计、颜值等',   1),
(6,  '好评',     'sentiment', '表达正面积极的情感', 1),
(7,  '中评',     'sentiment', '表达中立或一般的情感', 1),
(8,  '差评',     'sentiment', '表达负面消极的情感', 1);

-- 7.3 演示评论数据（38条，覆盖正面/负面/中性/混合场景）
-- 注：binlog 监听器首次启动默认从当前末尾开始消费；若需实时观察分析效果，
--     请在启动 flink_analysis_agent.py 后再执行新增/修改评论的 SQL。
INSERT INTO ecommerce_demo.ecommerce_comments (product_id, user_name, comment_text, rating, order_id) VALUES
-- 正面评论（15条）
(1,  '数码达人小王', '手机拍照效果超赞，夜景模式特别给力！鸿蒙系统流畅度也很满意，整体体验远超预期',                         5, 'ORD20240101A001'),
(2,  '程序员老张',   '品牌B笔记本性能杠杠的，日常开发和跑虚拟机毫无压力，续航也能撑一整天，非常满意',                    5, 'ORD20240102A002'),
(3,  '音乐发烧友',   '品牌C降噪耳机音质非常出色，降噪效果堪称一流，戴上之后世界瞬间安静了，强烈推荐',                        5, 'ORD20240103A003'),
(6,  '穿搭达人小李', '品牌E凉感面料很舒服，版型也很正，夏天穿特别凉快，性价比很高，一口气买了三件',                      5, 'ORD20240104A004'),
(7,  '跑步爱好者',   '品牌F气垫鞋跑起来非常舒适，缓震效果很好，鞋面透气性也不错，长时间穿着不累脚',                        4, 'ORD20240105A005'),
(10, '家务能手',     '品牌I吸尘器吸力太强了！家里角角落落的灰尘都能清理干净，特别是激光检测功能很实用',                        5, 'ORD20240106A006'),
(14, '护肤达人Amy',  '品牌M精华液用了两周就看到效果，皮肤明显更细腻有光泽了，虽然价格贵但值得投资',                          4, 'ORD20240107A007'),
(17, '零食控小陈',   '品牌P坚果礼盒包装很精美，坚果新鲜饱满，送人自用都很合适，性价比超高',                            5, 'ORD20240108A008'),
(11, '过敏体质用户', '品牌D空气净化器效果很明显，开了一晚房间里不再有异味了，睡眠质量也跟着提高了',                          4, 'ORD20240109A009'),
(8,  '北方用户',     '品牌G羽绒服保暖效果极佳，零下20度出门完全不冷，面料还防风防水，冬天必备',                            5, 'ORD20240110A010'),
(3,  '办公室白领',   '品牌C耳机在办公室用太合适了，降噪功能让同事的键盘声完全消失，午休时听音乐也很享受',                    5, 'ORD20240111A011'),
(4,  '学生党小赵',   '品牌D手机性价比之王！拍照、性能都不错，电池也耐用，作为学生用完全够用',                                4, 'ORD20240112A012'),
(15, '美容爱好者',   '品牌N精华肌底液用了一个月，毛孔确实变小了，肌肤状态稳定了很多，肤感也很舒适',                              4, 'ORD20240113A013'),
(5,  '设计师小刘',   '品牌B平板配上笔做设计简直太爽了，屏幕色彩准确，响应速度快，创意工作利器',                              5, 'ORD20240114A014'),
(13, '洁癖星人',     '品牌L电动牙刷清洁力很强，用了半年牙齿明显更干净了，牙龈也更健康，五种模式很实用',                      4, 'ORD20240115A015'),
-- 负面评论（10条）
(1,  '失望的用户',   '手机发热严重，玩游戏不到半小时就烫手，充电也特别慢，体验很差',                                    2, 'ORD20240116B001'),
(2,  '愤怒的买家',   '品牌B笔记本键盘又出问题了！空格键卡住按不下去，质量控制越来越差了',                              1, 'ORD20240117B002'),
(7,  '踩坑者',       '鞋子穿了两个月就脱胶了，质量太差了，品牌F现在做工不行，再也不买了',                                  1, 'ORD20240118B003'),
(10, '吐槽大妈',     '品牌I吸尘器价格太贵了，四千多买个吸尘器真的不值得，而且噪音也不小，性价比极低',                      2, 'ORD20240119B004'),
(14, '后悔的买家',   '品牌M精华液用了一瓶完全没效果，皮肤该干还是干，1590块钱白花了，客服还推卸责任',                          1, 'ORD20240120B005'),
(6,  '买家小周',     'T恤洗了一次就变形了，领口变大面料变薄，质量堪忧，便宜没好货',                                    2, 'ORD20240121B006'),
(9,  '牛仔裤控',     '品牌H尺码标注不准确，买回来穿不上，退换货流程特别繁琐，客服态度也不好',                            2, 'ORD20240122B007'),
(11, '鼻炎患者',     '品牌D净化器滤芯更换成本太高，三个月就要换一次，一年下来比机器还贵',                                2, 'ORD20240123B008'),
(16, '化妆新手',     '眼影盘颜色不实用，很多色号用不上，粉质也粗糙容易飞粉，不太推荐',                                  2, 'ORD20240124B009'),
(12, '品牌K老顾客',  '书架板材太薄了，装好之后晃晃悠悠的，承重也不行，放几本书就变形',                                  1, 'ORD20240125B010'),
-- 中性评论（8条）
(1,  '普通用户',     '手机还行吧，没什么特别惊艳的地方，日常够用',                                                  3, 'ORD20240126C001'),
(3,  '通勤族',       '耳机降噪还可以，但佩戴舒适度一般，戴久了耳朵有点疼',                                          3, 'ORD20240127C002'),
(6,  '路人甲',       'T恤一般般吧，没什么特别的，面料倒是还可以',                                                  3, 'ORD20240128C003'),
(18, '喝水人',       '品牌Q矿泉水就是正常的水，没啥特别的，价格还行',                                                  3, 'ORD20240129C004'),
(10, '中立买家',     '吸尘器功能还行，就是价格有点高，不确定值不值',                                                3, 'ORD20240130C005'),
(17, '吃货小胖',     '坚果味道还可以，就是感觉没有以前新鲜了，偶尔有几个空的',                                      3, 'ORD20240131C006'),
(15, '观望者',       '精华液用着还行，效果不明显也不差，继续观察吧',                                                3, 'ORD20240132C007'),
(13, '牙科关注者',   '牙刷功能挺多，但感觉和普通牙刷区别不大，可能需要更长时间体验',                                3, 'ORD20240133C008'),
-- 混合评论（5条）
(1,  '纠结的买家',   '东西不错但快递太暴力了，外包装都烂了，幸好手机没坏，不然肯定退货',                              3, 'ORD20240134D001'),
(14, '理性消费者',   '品牌M精华液效果确实好，但是价格实在太贵了，如果不是打折季绝对不会买',                                3, 'ORD20240135D002'),
(10, '精打细算',     '吸尘器功能强大吸力足，就是电池续航不太够，大户型一次打扫不完',                                  3, 'ORD20240136D003'),
(8,  '南方用户',     '羽绒服保暖确实好，但是在南方穿太热了，北方的朋友可以考虑入手',                                  4, 'ORD20240137D004'),
(4,  '性价比控',     '品牌D手机功能齐全价格实惠，但系统广告太多很烦人，有时候还卡顿',                                  3, 'ORD20240138D005');
