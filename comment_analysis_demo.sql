-- ============================================================
-- Real-Time E-Commerce Review Classification & Sentiment Demo
-- MySQL DDL, Grants, and Seed Data
-- ============================================================

-- 1. Create database
CREATE DATABASE IF NOT EXISTS ecommerce_demo
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_unicode_ci;

USE ecommerce_demo;

-- ------------------------------------------------------------
-- 2. Source reviews table (read incrementally via MySQL binlog)
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ecommerce_demo.ecommerce_comments (
  comment_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  product_id BIGINT NOT NULL COMMENT 'Associated product ID',
  user_name VARCHAR(50) NOT NULL COMMENT 'Reviewer username',
  comment_text TEXT NOT NULL COMMENT 'Review body text',
  rating INT DEFAULT 0 COMMENT 'User rating 1-5',
  order_id VARCHAR(64) COMMENT 'Order number',
  created_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT 'Review creation timestamp',
  INDEX idx_product_id (product_id),
  INDEX idx_created_time (created_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='E-commerce reviews source table';

-- ------------------------------------------------------------
-- 3. Category labels dimension table (dynamic topic taxonomy)
-- ------------------------------------------------------------
-- label_group values:
--   topic:     Topic taxonomy (dynamically loaded where is_active=1)
--   sentiment: Sentiment labels (Positive / Neutral / Negative)
--   quality:   Quality labels (High / Average / Poor)
CREATE TABLE IF NOT EXISTS ecommerce_demo.category_labels (
  label_id INT AUTO_INCREMENT PRIMARY KEY,
  label_name VARCHAR(50) NOT NULL COMMENT 'Label name',
  label_group VARCHAR(50) NOT NULL COMMENT 'Label group: sentiment/topic/quality',
  description VARCHAR(200) COMMENT 'Label description',
  is_active TINYINT DEFAULT 1 COMMENT 'Enabled flag: 1-active, 0-disabled',
  UNIQUE KEY uk_label_name (label_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Category labels dimension table';

-- ------------------------------------------------------------
-- 4. Products dimension table (enriches product name & category)
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ecommerce_demo.products (
  product_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  product_name VARCHAR(200) NOT NULL COMMENT 'Product name',
  category VARCHAR(50) NOT NULL COMMENT 'Top-level category: Electronics/Apparel/Home/Beauty/Food',
  sub_category VARCHAR(50) COMMENT 'Sub-category',
  brand VARCHAR(100) COMMENT 'Brand name',
  price DECIMAL(10,2) COMMENT 'Unit price'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Product information dimension table';

-- ------------------------------------------------------------
-- 5. AI analysis result table (dimension-enriched final labels)
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ecommerce_demo.comment_analysis_result (
  comment_id BIGINT PRIMARY KEY COMMENT 'Review ID referencing source table',
  product_id BIGINT COMMENT 'Product ID',
  product_name VARCHAR(200) COMMENT 'Product name enriched from products table',
  category VARCHAR(50) COMMENT 'Product category enriched from products table',
  user_name VARCHAR(50) COMMENT 'Reviewer username',
  comment_text TEXT COMMENT 'Review body text',
  rating INT COMMENT 'User rating 1-5',
  topic_category VARCHAR(50) COMMENT 'Topic category from category_labels',
  topic_confidence DOUBLE COMMENT 'Topic classification confidence (0 to 1)',
  sentiment_score DOUBLE COMMENT 'Sentiment score (-1.0 to 1.0)',
  sentiment_label VARCHAR(20) COMMENT 'Sentiment label: positive/negative/neutral',
  sentiment_confidence DOUBLE COMMENT 'Sentiment classification confidence (0 to 1)',
  processing_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT 'Analysis processing timestamp',
  INDEX idx_topic (topic_category),
  INDEX idx_sentiment (sentiment_label),
  INDEX idx_processing_time (processing_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='AI review analysis result table';

-- ------------------------------------------------------------
-- 6. Least-privilege grants (adjust host '%' as needed; run as root)
-- ------------------------------------------------------------
GRANT SELECT ON ecommerce_demo.* TO 'flink-agent'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ecommerce_demo.comment_analysis_result TO 'flink-agent'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink-agent'@'%';
FLUSH PRIVILEGES;

-- ============================================================
-- 7. Seed Data
-- ============================================================

-- 7.1 Products (18 items across Electronics, Apparel, Home, Beauty, Food)
INSERT IGNORE INTO ecommerce_demo.products (product_id, product_name, category, sub_category, brand, price) VALUES
(1,  'BrandA Flagship Smartphone',          'Electronics', 'Smartphone',    'BrandA',  6999.00),
(2,  'BrandB Ultrabook Laptop',             'Electronics', 'Laptop',        'BrandB',  8999.00),
(3,  'BrandC Wireless ANC Headphones',      'Electronics', 'Headphones',    'BrandC',  2499.00),
(4,  'BrandD Budget Smartphone',            'Electronics', 'Smartphone',    'BrandD',  1499.00),
(5,  'BrandB Pro Tablet',                   'Electronics', 'Tablet',        'BrandB',  4799.00),
(6,  'BrandE Cooling T-Shirt',              'Apparel',     'T-Shirt',       'BrandE',    99.00),
(7,  'BrandF Air-Cushion Running Shoes',    'Apparel',     'Running Shoes', 'BrandF',   899.00),
(8,  'BrandG Extreme-Cold Down Jacket',     'Apparel',     'Down Jacket',   'BrandG',  1299.00),
(9,  'BrandH Classic Jeans',                'Apparel',     'Jeans',         'BrandH',   599.00),
(10, 'BrandI Cordless Vacuum Cleaner',      'Home',        'Vacuum',        'BrandI',  4990.00),
(11, 'BrandD Air Purifier',                 'Home',        'Air Purifier',  'BrandD',  1499.00),
(12, 'BrandK Wooden Bookshelf',             'Home',        'Furniture',     'BrandK',   399.00),
(13, 'BrandL Electric Toothbrush',          'Home',        'Personal Care', 'BrandL',   399.00),
(14, 'BrandM Facial Essence 230ml',         'Beauty',      'Serum',         'BrandM',  1590.00),
(15, 'BrandN Repair Serum',                 'Beauty',      'Serum',         'BrandN',   980.00),
(16, 'BrandO Eyeshadow Palette',            'Beauty',      'Eyeshadow',     'BrandO',    79.00),
(17, 'BrandP Assorted Nuts Gift Box 1.5kg', 'Food',        'Snacks',        'BrandP',    99.00),
(18, 'BrandQ Natural Mineral Water 24x550ml','Food',       'Beverages',     'BrandQ',    42.00);

-- 7.2 Category labels
INSERT IGNORE INTO ecommerce_demo.category_labels (label_id, label_name, label_group, description, is_active) VALUES
(1,  'Product Quality',        'topic',     'Review discusses product quality, performance, craftsmanship, or defects', 1),
(2,  'Logistics & Delivery',   'topic',     'Review discusses shipping speed, delivery timeliness, or courier experience', 1),
(3,  'Customer Service',       'topic',     'Review discusses pre-sales/after-sales support, communication, or returns', 1),
(4,  'Value for Money',        'topic',     'Review discusses pricing fairness or whether the item is worth its price', 1),
(5,  'Packaging & Appearance', 'topic',     'Review discusses packaging condition, visual design, or aesthetics', 1),
(6,  'Positive',               'sentiment', 'Expresses positive sentiment', 1),
(7,  'Neutral',                'sentiment', 'Expresses neutral or mixed sentiment', 1),
(8,  'Negative',               'sentiment', 'Expresses negative sentiment', 1);

-- 7.3 Sample reviews (38 items covering positive, negative, neutral, and mixed cases)
-- Note: The binlog consumer starts from the current binlog end on first startup.
--       To watch live analysis, start flink_analysis_agent.py before inserting or updating rows.
INSERT INTO ecommerce_demo.ecommerce_comments (product_id, user_name, comment_text, rating, order_id) VALUES
-- Positive reviews (15)
(1,  'tech_wang',     'Amazing camera quality, especially night mode! The OS feels super smooth and far exceeded my expectations.', 5, 'ORD20240101A001'),
(2,  'dev_zhang',     'BrandB laptop performance is rock solid, handles daily coding and VMs effortlessly, and battery lasts all day.', 5, 'ORD20240102A002'),
(3,  'audiophile_m',  'Outstanding sound quality and top-notch noise cancellation on BrandC headphones. Highly recommended!', 5, 'ORD20240103A003'),
(6,  'style_li',      'The BrandE cooling fabric feels super comfortable and fits great in summer. Amazing value, bought three!', 5, 'ORD20240104A004'),
(7,  'runner_pro',    'BrandF running shoes have great cushioning and breathable mesh; comfortable even after long runs.', 4, 'ORD20240105A005'),
(10, 'clean_home',    'BrandI vacuum has incredible suction power and the laser dust detector makes cleaning corners effortless.', 5, 'ORD20240106A006'),
(14, 'skincare_amy',  'Saw visible results after two weeks with BrandM essence; my skin looks smoother and brighter. Worth the investment.', 4, 'ORD20240107A007'),
(17, 'snack_chen',    'BrandP nut gift box looks great, the nuts are super fresh and crunchy, and the price is awesome.', 5, 'ORD20240108A008'),
(11, 'allergy_user',  'BrandD air purifier cleared odors overnight and noticeably improved my sleep quality.', 4, 'ORD20240109A009'),
(8,  'north_buyer',   'BrandG down jacket keeps me warm even at -20C, plus it is windproof and water-resistant. Winter essential!', 5, 'ORD20240110A010'),
(3,  'office_worker', 'Perfect headphones for the office; blocks out keyboard noise completely and sounds great during lunch breaks.', 5, 'ORD20240111A011'),
(4,  'student_zhao',  'Best value smartphone! Solid camera, smooth performance, and long battery life for students.', 4, 'ORD20240112A012'),
(15, 'beauty_fan',    'Used BrandN serum for a month; pores look smaller, skin feels calmer, and texture absorbs nicely.', 4, 'ORD20240113A013'),
(5,  'designer_liu',  'Drawing on BrandB tablet with the stylus is a joy—accurate colors and instant response.', 5, 'ORD20240114A014'),
(13, 'dental_care',   'BrandL electric toothbrush cleans thoroughly; my teeth feel cleaner and gums healthier after six months.', 4, 'ORD20240115A015'),
-- Negative reviews (10)
(1,  'letdown_user',  'The phone overheats badly, gets burning hot within 30 minutes of gaming, and charges way too slowly. Terrible experience.', 2, 'ORD20240116B001'),
(2,  'angry_buyer',   'BrandB laptop keyboard broke again! The spacebar is stuck and quality control keeps getting worse.', 1, 'ORD20240117B002'),
(7,  'unhappy_jog',   'The sole started peeling off after just two months. Terrible build quality from BrandF, never buying again.', 1, 'ORD20240118B003'),
(10, 'frugal_mom',    'BrandI vacuum is way overpriced and quite noisy; not worth nearly five thousand, awful value for money.', 2, 'ORD20240119B004'),
(14, 'regret_buyer',  'Finished a whole bottle of BrandM essence with zero effect; wasted 1590 and customer service just dodged responsibility.', 1, 'ORD20240120B005'),
(6,  'buyer_zhou',    'The T-shirt stretched out of shape after one wash and the fabric thinned out. Poor quality.', 2, 'ORD20240121B006'),
(9,  'denim_lover',   'BrandH sizing chart is inaccurate, the return process was a hassle, and support was rude.', 2, 'ORD20240122B007'),
(11, 'rhinitis_u',    'Replacement filters for BrandD purifier are insanely expensive—changing every three months costs more than the unit.', 2, 'ORD20240123B008'),
(16, 'makeup_newbie', 'Most shades in this eyeshadow palette are impractical and the powder is chalky with heavy fallout.', 2, 'ORD20240124B009'),
(12, 'brandk_fan',    'The bookshelf panels are way too thin; it wobbles after assembly and bends under just a few books.', 1, 'ORD20240125B010'),
-- Neutral reviews (8)
(1,  'regular_user',  'The phone is okay, nothing particularly impressive, but fine for daily use.', 3, 'ORD20240126C001'),
(3,  'commuter_x',    'Noise cancellation is decent, though comfort is average and my ears hurt after wearing them for long.', 3, 'ORD20240127C002'),
(6,  'casual_shop',   'Pretty ordinary T-shirt, nothing special, though the fabric feels acceptable.', 3, 'ORD20240128C003'),
(18, 'water_drinker', 'BrandQ mineral water tastes like normal water, nothing unusual, reasonable price.', 3, 'ORD20240129C004'),
(10, 'neutral_buy',   'Vacuum works fine, just a bit pricey, not sure if it is fully worth the cost.', 3, 'ORD20240130C005'),
(17, 'foodie_p',      'Nuts taste okay, just not as fresh as before and a few shells were empty.', 3, 'ORD20240131C006'),
(15, 'wait_and_see',  'Serum feels fine so far, neither dramatic improvement nor irritation; will keep observing.', 3, 'ORD20240132C007'),
(13, 'brush_tester',  'Lots of modes on the toothbrush, though it feels similar to a regular brush for now.', 3, 'ORD20240133C008'),
-- Mixed reviews (5)
(1,  'torn_buyer',    'The phone itself is great, but the courier crushed the outer box badly—lucky the phone was intact.', 3, 'ORD20240134D001'),
(14, 'smart_shopper', 'BrandM essence really works well, but the regular price is far too high outside major sales.', 3, 'ORD20240135D002'),
(10, 'budget_calc',   'Strong suction and useful features, but battery life is too short to clean a large apartment in one go.', 3, 'ORD20240136D003'),
(8,  'south_buyer',   'Super warm down jacket, though a bit too warm for southern winters—better suited for northern climates.', 4, 'ORD20240137D004'),
(4,  'value_hunter',  'BrandD phone is affordable with great specs, but system ads are annoying and it occasionally stutters.', 3, 'ORD20240138D005');
