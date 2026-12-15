# FraudShield – Big Data Fraud Detection Platform
A Big Data and Machine Learning platform designed to analyze bank account opening applications and identify potentially fraudulent activities through batch processing and near-real-time prediction.

## Project Overview
FraudShield aims to detect suspicious bank account applications by combining distributed data processing, data analytics, Machine Learning, and event streaming.

The project uses the Bank Account Fraud Dataset Suite (NeurIPS 2022), containing 1,000,000 records and 32 columns.

The architecture combines two processing approaches:

- **Batch Processing:** Historical data analysis and Machine Learning model training.
- **Stream Processing:** Near-real-time analysis of new applications using Kafka and Spark Structured Streaming.

## Objectives

- Store and process large datasets using Hadoop HDFS.
- Identify fraud patterns using Apache Pig.
- Organize analytical results using Apache Hive.
- Perform analytical queries using Spark SQL.
- Train and evaluate fraud detection models using Spark MLlib.
- Process new application events using Kafka and Spark Structured Streaming.
- Provide an interactive interface using Streamlit.

## Architecture

### 1. Batch Processing Architecture

```
              Bank Fraud Dataset
                    Base.csv
                       |
                       v
                  Hadoop HDFS
                       |
                       v
                   Apache Pig
              (5 Fraud Analyses)
                       |
                       v
                  Apache Hive
              (External Tables)
                       |
                       v
                  Apache Spark
                     SQL
              (Decision Support)

              Base.csv (HDFS)
                       |
                       v
                  Spark MLlib
              (Model Training)
                       |
                       v
                Trained Models
                       |
                       v
                  Hadoop HDFS
```

### 2. Near-Real-Time Architecture

```
             Streamlit Application
               (Input Form)
                      |
                      v
                Kafka Producer
                      |
                      v
             fraud-applications
                      |
                      v
          Spark Structured Streaming
                      |
                      v
             Trained MLlib Model
                      |
                      v
               Fraud Prediction
                      |
                      v
                fraud-results
                      |
                      v
             Streamlit Interface
             (Prediction Result)
```

## Technologies Used

Technology | Role

Python | Data processing and integration

Apache Hadoop | Distributed storage infrastructure

HDFS | Distributed data storage

Apache Pig | Fraud pattern analysis

Apache Hive | Data organization and querying

Apache Spark SQL | Analytical queries and decision support

Spark MLlib | Machine Learning model training

Apache Kafka | Event streaming and messaging

Spark Structured Streaming | Near-real-time data processing

Streamlit | Interactive user interface

Docker | Containerization and environment management

## Data Analysis with Apache Pig
Five analytical scripts were developed to investigate potential fraud patterns.

Analysis | Objective

Device Fraud Analysis | Analyze device email activity

Identity Fraud Analysis | Examine identity-related indicators

Velocity Fraud Analysis | Study transaction/application velocity variables

Behavior Profile Analysis | Analyze combinations of device and session behavior

Identity Activity Patterns | Explore relationships between identity and activity indicators

### Selected Findings

- Device Fraud Analysis: The group with two distinct device emails had a fraud rate of approximately 4.09%.
- Identity Fraud Analysis: The low name/email similarity group had a fraud rate of approximately 1.72%.
- Velocity Fraud Analysis: Fraud rates varied across different velocity groups.
- Behavior Profile Analysis: The group with two distinct device emails and no keep-alive session had a fraud rate of approximately 4.93%.
- Identity Activity Patterns: The low similarity and low velocity group had a fraud rate of approximately 1.87%.
These results describe statistical associations within groups. They do not establish causal relationships or prove that an individual application is fraudulent.

## Machine Learning
Two Logistic Regression approaches were implemented and compared using Spark MLlib.

**Approach 1 – Class Weighting**

- Uses the original training distribution.
- Applies class weights to address the imbalance.
**Approach 2 – Undersampling**

- Reduces the number of normal applications.
- Uses an approximate normal-to-fraud ratio of 10:1 in the training data.
Both approaches were evaluated on the original, untouched test set.

### Evaluation Results

Metric | Class Weighting | Undersampling

Precision | 17.20% | 16.99%

Recall | 27.94% | 28.44%

F1-score | 21.29% | 21.27%

ROC-AUC | 87.32% | 87.26%

PR-AUC | 12.56% | 12.83%

Decision Threshold | 0.90 | 0.45
**Selected primary model:** Class Weighting, with a threshold of 0.90.

The two approaches produced very similar results. Class Weighting achieved a slightly higher F1-score, while Undersampling achieved slightly higher Recall and PR-AUC.

Accuracy alone was not used as the main evaluation metric because the dataset is highly imbalanced.

## Project Structure

```
fraudshield-kit/
│
├── data/
│
├── spark-conf/
│
├── work/
│   ├── pig/
│   │   ├── 01_device_fraud_analysis.pig
│   │   ├── 02_identity_fraud_analysis.pig
│   │   ├── 03_velocity_fraud_analysis.pig
│   │   ├── 04_behavior_profile_analysis.pig
│   │   └── 05_identity_activity_patterns.pig
│   │
│   ├── hive/
│   │   └── 01_tables.hql
│   │
│   ├── spark/
│   │   ├── fraud_decision_support.py
│   │   └── fraud_detection_model.py
│   │
│   └── kafka/
│       ├── fraud_producer.py
│       └── fraud_streaming_consumer.py
│
├── app/
│   └── app.py
│
└── docker-compose.yml
```

## Installation and Execution

### Prerequisites

- Windows 10/11 or Linux
- Docker Desktop with Docker Compose
- At least 8 GB RAM recommended
- Git

### 1. Clone the Repository

```
git clone YOUR_GITHUB_REPOSITORY_URL
cd fraudshield-kit
```

### 2. Prepare the Dataset
Download the Bank Account Fraud Dataset Suite from Kaggle:

[https://www.kaggle.com/datasets/sgpjesus/bank-account-fraud-dataset-neurips-2022](https://www.kaggle.com/datasets/sgpjesus/bank-account-fraud-dataset-neurips-2022)

Place the original CSV file in the project's data directory and follow the HDFS loading procedure.

### 3. Start Docker Services

```
docker compose up -d
```
Start Kafka:

```
docker compose --profile streaming up -d kafka
```
Check running containers:

```
docker compose ps
```

### 4. Check HDFS Data

```
docker compose exec tools hdfs dfs -ls /fraudshield/raw
```

### 5. Start Spark Streaming
Open a terminal and execute:

```
docker compose exec spark /opt/spark/bin/spark-submit \
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
--driver-memory 3g \
/work/kafka/fraud_streaming_consumer.py
```
Keep this terminal running.

### 6. Start the Streamlit Application
Open another terminal:

```
docker compose exec spark python3 -m streamlit run /work/app/app.py --server.address 0.0.0.0 --server.port 8501
```
Open the application:

[http://localhost:8501](http://localhost:8501)

### 7. Test a New Application

1. Enter applicant information in the Streamlit form.
2. Submit the application.
3. The Kafka Producer sends the event to the `fraud-applications` topic.
4. Spark Structured Streaming processes the event.
5. The trained MLlib model calculates the fraud probability.
6. The prediction is returned through the `fraud-results` topic.
7. The interface displays the prediction.

## HDFS Storage
Main HDFS directories:

```
/fraudshield/
│
├── raw/
├── clean/
├── processed/
│   ├── pig/
│   └── spark/
└── models/
    ├── logistic_regression_weighted/
    └── logistic_regression_undersampled/
```

## Important Notes

- The original dataset is not included in this repository. Download it separately from Kaggle.
- Trained models are stored in HDFS and must be available before running the streaming consumer.
- The streaming application uses the selected model and its configured decision threshold.
- The reported metrics are experimental results on the project's test split, not a guarantee of production performance.
- The project is an academic prototype and should not be used as the sole basis for real financial decisions.

## Learning Outcomes
Through this project, we gained practical experience in:

- Distributed data storage and processing.
- Big Data pipeline design and integration.
- Data analysis using Pig and Hive.
- Machine Learning with Apache Spark.
- Imbalanced classification and model evaluation.
- Event-driven architecture using Kafka.
- Near-real-time processing with Spark Structured Streaming.
- Containerized deployment using Docker.

**Academic Big Data Project**


## Dataset Reference
Bank Account Fraud Dataset Suite – NeurIPS 2022

[https://www.kaggle.com/datasets/sgpjesus/bank-account-fraud-dataset-neurips-2022](https://www.kaggle.com/datasets/sgpjesus/bank-account-fraud-dataset-neurips-2022)