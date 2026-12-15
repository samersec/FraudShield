
-- ============================================================
-- FRAUDSHIELD - SCRIPT 04
-- BEHAVIOR PROFILE ANALYSIS
-- Combination of device and session indicators
-- ============================================================

-- 1. Load dataset from HDFS
raw_data = LOAD '/fraudshield/raw/Base.csv'
    USING PigStorage(',');

-- 2. Keep valid fraud labels
valid_data = FILTER raw_data
    BY $0 == '0' OR $0 == '1';

-- 3. Extract required columns
-- $0  = fraud_bool
-- $28 = keep_alive_session
-- $29 = device_distinct_emails_8w

typed_data = FOREACH valid_data GENERATE
    (int)$0 AS fraud,
    (int)$28 AS keep_alive_session,
    (int)$29 AS device_emails;

-- 4. Group by combined behavior indicators
grouped_data = GROUP typed_data BY (
    device_emails,
    keep_alive_session
);

-- 5. Calculate statistics
summary = FOREACH grouped_data GENERATE
    FLATTEN(group),
    COUNT(typed_data) AS total_requests,
    SUM(typed_data.fraud) AS fraud_count;

-- 6. Calculate normal requests and fraud rate
results = FOREACH summary GENERATE
    $0 AS device_emails,
    $1 AS keep_alive_session,
    $2 AS total_requests,
    $3 AS fraud_count,
    ($2 - $3) AS normal_count,
    ((double)$3 * 100.0 / (double)$2) AS fraud_rate_pct;

-- 7. Store results in HDFS
STORE results INTO
    '/fraudshield/processed/pig/behavior_profile_analysis'
    USING PigStorage('\t');
