-- =====================================================
-- FRAUDSHIELD - IDENTITY FRAUD ANALYSIS
-- Apache Pig 0.18.0
-- =====================================================

-- 1. Load raw dataset from HDFS
raw_data = LOAD '/fraudshield/raw/Base.csv'
    USING PigStorage(',');

-- 2. Remove CSV header
valid_data = FILTER raw_data
    BY $0 == '0' OR $0 == '1';

-- 3. Extract identity-related fields
-- $0  = fraud_bool
-- $2  = name_email_similarity
-- $14 = date_of_birth_distinct_emails_4w
-- $17 = email_is_free

typed_data = FOREACH valid_data GENERATE
    (int)$0 AS fraud,
    (double)$2 AS name_similarity,
    (int)$14 AS dob_distinct_emails,
    (int)$17 AS email_is_free;

-- =====================================================
-- ANALYSIS 1: NAME / EMAIL SIMILARITY
-- =====================================================

similarity_data = FOREACH typed_data GENERATE
    fraud,
    (
        name_similarity < 0.30 ? 'Low' :
        (name_similarity < 0.70 ? 'Medium' : 'High')
    ) AS category;

similarity_grouped = GROUP similarity_data BY category;

similarity_results = FOREACH similarity_grouped {
    total = COUNT(similarity_data);
    frauds = SUM(similarity_data.fraud);

    GENERATE
        'Name_Email_Similarity' AS analysis,
        group AS category,
        total AS total_requests,
        frauds AS fraud_count,
        (total - frauds) AS normal_count,
        ((double)frauds * 100.0 / (double)total)
            AS fraud_rate_pct;
};

-- =====================================================
-- ANALYSIS 2: DISTINCT EMAILS PER DATE OF BIRTH
-- =====================================================

dob_data = FOREACH typed_data GENERATE
    fraud,
    (
        dob_distinct_emails <= 9 ? 'Low' :
        (dob_distinct_emails <= 16 ? 'Medium' : 'High')
    ) AS category;

dob_grouped = GROUP dob_data BY category;

dob_results = FOREACH dob_grouped {
    total = COUNT(dob_data);
    frauds = SUM(dob_data.fraud);

    GENERATE
        'DOB_Distinct_Emails' AS analysis,
        group AS category,
        total AS total_requests,
        frauds AS fraud_count,
        (total - frauds) AS normal_count,
        ((double)frauds * 100.0 / (double)total)
            AS fraud_rate_pct;
};

-- =====================================================
-- ANALYSIS 3: FREE EMAIL
-- =====================================================

email_data = FOREACH typed_data GENERATE
    fraud,
    (email_is_free == 1 ? 'Free' : 'NonFree') AS category;

email_grouped = GROUP email_data BY category;

email_results = FOREACH email_grouped {
    total = COUNT(email_data);
    frauds = SUM(email_data.fraud);

    GENERATE
        'Email_Type' AS analysis,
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
    similarity_results,
    dob_results,
    email_results;

-- 4. Display results
DUMP all_results;

-- 5. Store results in HDFS
STORE all_results INTO
    '/fraudshield/processed/pig/identity_fraud_analysis'
    USING PigStorage('\t');
