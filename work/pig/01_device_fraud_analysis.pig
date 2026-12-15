-- =====================================================
-- FRAUDSHIELD - DEVICE FRAUD ANALYSIS
-- Apache Pig 0.18.0
-- =====================================================

-- 1. Load raw dataset from HDFS
raw_data = LOAD '/fraudshield/raw/Base.csv'
    USING PigStorage(',');

-- 2. Remove CSV header
valid_data = FILTER raw_data
    BY $0 == '0' OR $0 == '1';

-- 3. Extract required fields
-- $0  = fraud_bool
-- $29 = device_distinct_emails_8w

typed_data = FOREACH valid_data GENERATE
    (int)$29 AS device_emails,
    (int)$0 AS fraud;

-- 4. Create device categories
unknown_data = FILTER typed_data BY device_emails == -1;
no_email_data = FILTER typed_data BY device_emails == 0;
single_email_data = FILTER typed_data BY device_emails == 1;
multiple_emails_data = FILTER typed_data BY device_emails == 2;

-- 5. Assign category labels
unknown_rows = FOREACH unknown_data
    GENERATE 'Unknown' AS category, fraud;

no_email_rows = FOREACH no_email_data
    GENERATE 'No_email' AS category, fraud;

single_email_rows = FOREACH single_email_data
    GENERATE 'Single_email' AS category, fraud;

multiple_email_rows = FOREACH multiple_emails_data
    GENERATE 'Multiple_emails' AS category, fraud;

-- 6. Combine categories
categorized_data = UNION
    unknown_rows,
    no_email_rows,
    single_email_rows,
    multiple_email_rows;

-- 7. Group by device category
grouped_data = GROUP categorized_data BY category;

-- 8. Calculate statistics
results = FOREACH grouped_data {
    total = COUNT(categorized_data);
    frauds = SUM(categorized_data.fraud);

    GENERATE
        group AS category,
        total AS total_requests,
        frauds AS fraud_count,
        (total - frauds) AS normal_count,
        ((double)frauds * 100.0 / (double)total)
            AS fraud_rate_pct;
};

-- 9. Display results
DUMP results;

-- 10. Store results in HDFS
STORE results INTO
    '/fraudshield/processed/pig/device_fraud_analysis'
    USING PigStorage('\t');
