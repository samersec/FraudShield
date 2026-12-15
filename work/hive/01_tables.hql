
CREATE DATABASE IF NOT EXISTS fraudshield;
USE fraudshield;

-- 1. Device Fraud Analysis
DROP TABLE IF EXISTS device_fraud_analysis;

CREATE EXTERNAL TABLE device_fraud_analysis (
    category STRING,
    total_requests BIGINT,
    fraud_count BIGINT,
    normal_count BIGINT,
    fraud_rate_pct DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/fraudshield/processed/pig/device_fraud_analysis';


-- 2. Identity Fraud Analysis
DROP TABLE IF EXISTS identity_fraud_analysis;

CREATE EXTERNAL TABLE identity_fraud_analysis (
    indicator STRING,
    category STRING,
    total_requests BIGINT,
    fraud_count BIGINT,
    normal_count BIGINT,
    fraud_rate_pct DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/fraudshield/processed/pig/identity_fraud_analysis';


-- 3. Velocity Fraud Analysis
DROP TABLE IF EXISTS velocity_fraud_analysis;

CREATE EXTERNAL TABLE velocity_fraud_analysis (
    indicator STRING,
    category STRING,
    total_requests BIGINT,
    fraud_count BIGINT,
    normal_count BIGINT,
    fraud_rate_pct DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/fraudshield/processed/pig/velocity_fraud_analysis';


-- 4. Behavior Profile Analysis
DROP TABLE IF EXISTS behavior_profile_analysis;

CREATE EXTERNAL TABLE behavior_profile_analysis (
    device_emails INT,
    keep_alive_session INT,
    total_requests BIGINT,
    fraud_count BIGINT,
    normal_count BIGINT,
    fraud_rate_pct DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/fraudshield/processed/pig/behavior_profile_analysis';


-- 5. Identity Activity Patterns
DROP TABLE IF EXISTS identity_activity_patterns;

CREATE EXTERNAL TABLE identity_activity_patterns (
    indicator STRING,
    category_1 STRING,
    category_2 STRING,
    total_requests BIGINT,
    fraud_count BIGINT,
    normal_count BIGINT,
    fraud_rate_pct DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/fraudshield/processed/pig/identity_activity_patterns';


-- 6. Basic validation
SELECT COUNT(*) AS device_rows FROM device_fraud_analysis;
SELECT COUNT(*) AS identity_rows FROM identity_fraud_analysis;
SELECT COUNT(*) AS velocity_rows FROM velocity_fraud_analysis;
SELECT COUNT(*) AS behavior_rows FROM behavior_profile_analysis;
SELECT COUNT(*) AS identity_activity_rows FROM identity_activity_patterns;
