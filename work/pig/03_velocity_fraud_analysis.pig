-- =====================================================
-- FRAUDSHIELD - VELOCITY FRAUD ANALYSIS
-- Apache Pig 0.18.0
-- =====================================================

-- 1. Load raw dataset from HDFS
raw_data = LOAD '/fraudshield/raw/Base.csv'
    USING PigStorage(',');

-- 2. Remove CSV header
valid_data = FILTER raw_data
    BY $0 == '0' OR $0 == '1';

-- 3. Extract velocity-related fields
-- $0  = fraud_bool
-- $21 = velocity_6h
-- $22 = velocity_24h
-- $23 = velocity_4w

typed_data = FOREACH valid_data GENERATE
    (int)$0 AS fraud,
    (double)$10 AS velocity_6h,
    (double)$11 AS velocity_24h,
    (double)$12 AS velocity_4w;

-- =====================================================
-- ANALYSIS 1: VELOCITY 6 HOURS
-- =====================================================

velocity_6h_data = FOREACH typed_data GENERATE
    fraud,
    (
        velocity_6h <= 5319.76890127167 ? 'Low' :
        (velocity_6h <= 9638.82659095201 ? 'Medium' : 'High')
    ) AS category;

velocity_6h_grouped = GROUP velocity_6h_data BY category;

velocity_6h_results = FOREACH velocity_6h_grouped {
    total = COUNT(velocity_6h_data);
    frauds = SUM(velocity_6h_data.fraud);

    GENERATE
        'Velocity_6h' AS analysis,
        group AS category,
        total AS total_requests,
        frauds AS fraud_count,
        (total - frauds) AS normal_count,
        ((double)frauds * 100.0 / (double)total)
            AS fraud_rate_pct;
};

-- =====================================================
-- ANALYSIS 2: VELOCITY 24 HOURS
-- =====================================================

velocity_24h_data = FOREACH typed_data GENERATE
    fraud,
    (
        velocity_24h <= 4749.91870887715 ? 'Low' :
        (velocity_24h <= 6820.75019753961 ? 'Medium' : 'High')
    ) AS category;

velocity_24h_grouped = GROUP velocity_24h_data BY category;

velocity_24h_results = FOREACH velocity_24h_grouped {
    total = COUNT(velocity_24h_data);
    frauds = SUM(velocity_24h_data.fraud);

    GENERATE
        'Velocity_24h' AS analysis,
        group AS category,
        total AS total_requests,
        frauds AS fraud_count,
        (total - frauds) AS normal_count,
        ((double)frauds * 100.0 / (double)total)
            AS fraud_rate_pct;
};

-- =====================================================
-- ANALYSIS 3: VELOCITY 4 WEEKS
-- =====================================================

velocity_4w_data = FOREACH typed_data GENERATE
    fraud,
    (
        velocity_4w <= 4913.43569123354 ? 'Low' :
        (velocity_4w <= 6001.66252231887 ? 'Medium' : 'High')
    ) AS category;

velocity_4w_grouped = GROUP velocity_4w_data BY category;

velocity_4w_results = FOREACH velocity_4w_grouped {
    total = COUNT(velocity_4w_data);
    frauds = SUM(velocity_4w_data.fraud);

    GENERATE
        'Velocity_4w' AS analysis,
        group AS category,
        total AS total_requests,
        frauds AS fraud_count,
        (total - frauds) AS normal_count,
        ((double)frauds * 100.0 / (double)total)
            AS fraud_rate_pct;
};

-- =====================================================
-- COMBINE ALL ANALYSIS RESULTS
-- =====================================================

all_results = UNION
    velocity_6h_results,
    velocity_24h_results,
    velocity_4w_results;

-- 4. Display results
DUMP all_results;

-- 5. Store results in HDFS
STORE all_results INTO
    '/fraudshield/processed/pig/velocity_fraud_analysis'
    USING PigStorage('\t');
