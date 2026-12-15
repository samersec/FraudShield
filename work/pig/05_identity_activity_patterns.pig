-- ============================================================
-- FRAUDSHIELD - SCRIPT 05
-- IDENTITY AND ACTIVITY PATTERNS
-- ============================================================

-- 1. Load dataset
raw_data = LOAD '/fraudshield/raw/Base.csv'
    USING PigStorage(',');

-- 2. Keep valid records
valid_data = FILTER raw_data
    BY $0 == '0' OR $0 == '1';

-- 3. Extract variables
typed_data = FOREACH valid_data GENERATE
    (int)$0 AS fraud,
    (double)$2 AS name_similarity,
    (int)$14 AS dob_emails,
    (double)$10 AS velocity_6h,
    (int)$17 AS email_free;

-- ============================================================
-- ANALYSIS A: NAME-EMAIL SIMILARITY x VELOCITY 6H
-- ============================================================

-- 4. Split by name-email similarity
SPLIT typed_data INTO
    sim_low IF name_similarity < 0.30,
    sim_medium IF name_similarity >= 0.30 AND name_similarity < 0.70,
    sim_high IF name_similarity >= 0.70;

-- 5. Split each similarity group by velocity

SPLIT sim_low INTO
    sl_vlow IF velocity_6h <= 5319.76890127167,
    sl_vmedium IF velocity_6h > 5319.76890127167 AND velocity_6h <= 9638.82659095201,
    sl_vhigh IF velocity_6h > 9638.82659095201;

SPLIT sim_medium INTO
    sm_vlow IF velocity_6h <= 5319.76890127167,
    sm_vmedium IF velocity_6h > 5319.76890127167 AND velocity_6h <= 9638.82659095201,
    sm_vhigh IF velocity_6h > 9638.82659095201;

SPLIT sim_high INTO
    sh_vlow IF velocity_6h <= 5319.76890127167,
    sh_vmedium IF velocity_6h > 5319.76890127167 AND velocity_6h <= 9638.82659095201,
    sh_vhigh IF velocity_6h > 9638.82659095201;

-- 6. Generate the 9 combinations
a1 = FOREACH sl_vlow GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'Low' AS category_a, 'Low' AS category_b;
a2 = FOREACH sl_vmedium GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'Low' AS category_a, 'Medium' AS category_b;
a3 = FOREACH sl_vhigh GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'Low' AS category_a, 'High' AS category_b;

a4 = FOREACH sm_vlow GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'Medium' AS category_a, 'Low' AS category_b;
a5 = FOREACH sm_vmedium GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'Medium' AS category_a, 'Medium' AS category_b;
a6 = FOREACH sm_vhigh GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'Medium' AS category_a, 'High' AS category_b;

a7 = FOREACH sh_vlow GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'High' AS category_a, 'Low' AS category_b;
a8 = FOREACH sh_vmedium GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'High' AS category_a, 'Medium' AS category_b;
a9 = FOREACH sh_vhigh GENERATE fraud, 'Similarity_Velocity' AS analysis_type, 'High' AS category_a, 'High' AS category_b;

similarity_results = UNION a1, a2, a3, a4, a5, a6, a7, a8, a9;

-- ============================================================
-- ANALYSIS B: DOB DISTINCT EMAILS x EMAIL TYPE
-- ============================================================

-- 7. Split by DOB distinct emails
SPLIT typed_data INTO
    dob_low IF dob_emails <= 9,
    dob_medium IF dob_emails > 9 AND dob_emails <= 16,
    dob_high IF dob_emails > 16;

-- 8. Split each DOB group by email type
SPLIT dob_low INTO
    dl_free IF email_free == 1,
    dl_nonfree IF email_free == 0;

SPLIT dob_medium INTO
    dm_free IF email_free == 1,
    dm_nonfree IF email_free == 0;

SPLIT dob_high INTO
    dh_free IF email_free == 1,
    dh_nonfree IF email_free == 0;

-- 9. Generate the 6 combinations
b1 = FOREACH dl_free GENERATE fraud, 'DOB_Email_Type' AS analysis_type, 'Low' AS category_a, 'Free' AS category_b;
b2 = FOREACH dl_nonfree GENERATE fraud, 'DOB_Email_Type' AS analysis_type, 'Low' AS category_a, 'NonFree' AS category_b;

b3 = FOREACH dm_free GENERATE fraud, 'DOB_Email_Type' AS analysis_type, 'Medium' AS category_a, 'Free' AS category_b;
b4 = FOREACH dm_nonfree GENERATE fraud, 'DOB_Email_Type' AS analysis_type, 'Medium' AS category_a, 'NonFree' AS category_b;

b5 = FOREACH dh_free GENERATE fraud, 'DOB_Email_Type' AS analysis_type, 'High' AS category_a, 'Free' AS category_b;
b6 = FOREACH dh_nonfree GENERATE fraud, 'DOB_Email_Type' AS analysis_type, 'High' AS category_a, 'NonFree' AS category_b;

dob_results = UNION b1, b2, b3, b4, b5, b6;

-- ============================================================
-- FINAL COMBINED ANALYSIS
-- ============================================================

-- 10. Combine both analyses
all_patterns = UNION similarity_results, dob_results;

-- 11. Group by analysis and categories
grouped_patterns = GROUP all_patterns BY (
    analysis_type,
    category_a,
    category_b
);

-- 12. Calculate statistics
summary = FOREACH grouped_patterns GENERATE
    FLATTEN(group),
    COUNT(all_patterns) AS total_requests,
    SUM(all_patterns.fraud) AS fraud_count;

-- 13. Calculate normal requests and fraud rate
results = FOREACH summary GENERATE
    $0 AS analysis_type,
    $1 AS category_a,
    $2 AS category_b,
    $3 AS total_requests,
    $4 AS fraud_count,
    ($3 - $4) AS normal_count,
    ((double)$4 * 100.0 / (double)$3) AS fraud_rate_pct;

-- 14. Store results in HDFS
STORE results INTO
    '/fraudshield/processed/pig/identity_activity_patterns'
    USING PigStorage('\t');
