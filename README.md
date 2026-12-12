# 🏥 Instant Health Alert System
### Real-Time Healthcare Monitoring & Automated Alerting Pipeline on AWS

## 📌 Project Overview

The **Instant Health Alert System** is an end-to-end healthcare data engineering project that combines batch processing and real-time stream processing to monitor patient vital signs and identify potential health abnormalities.

The system continuously ingests patient vital readings, including **heart rate and blood pressure**, enriches the incoming data with patient demographic and contact information, and evaluates readings against age-specific clinical thresholds.

When an abnormal reading is detected, the system automatically generates a health alert and delivers an email notification using **Amazon Simple Notification Service (SNS)**.

The project demonstrates how distributed data engineering technologies can be integrated to build a real-time healthcare monitoring and alerting solution.

## 🎯 Project Objectives

- Build a batch ingestion pipeline to import patient demographic and contact information from Amazon RDS.
- Store age-based clinical thresholds using Apache HBase.
- Implement real-time patient vital sign ingestion using Apache Kafka.
- Process streaming data using Apache Spark Streaming.
- Store processed vital sign records in HDFS using partitioned Snappy Parquet files.
- Integrate patient information, vital readings, and clinical thresholds to detect anomalies.
- Generate automated email notifications through Amazon SNS.
- Demonstrate batch and streaming data integration in a healthcare use case.

## 🏗️ System Architecture

The architecture consists of four major stages:

### 1. Batch Patient Contact Information Ingestion
**Amazon RDS → Apache Sqoop → HDFS → Apache Hive**

- Patient demographic and contact information is maintained in Amazon RDS.
- Apache Sqoop imports patient records from RDS into HDFS.
- Apache Hive exposes the imported records through an external table named `Patients_Contact_Info`.
- The patient information is later used to enrich incoming vital sign records.

### 2. Clinical Threshold Reference Management
**Apache HBase ↔ Apache Hive**

- Age-based clinical threshold rules are maintained in Apache HBase.
- Two age groups are considered:
  - 0–40 years
  - 41–100 years
- Thresholds are defined for heart rate and blood pressure.
- Apache Hive provides a structured interface to access HBase records through `Threshold_Reference_Table`.
- These reference values support age-aware anomaly detection.

### 3. Real-Time Vital Signs Streaming
**Python Producer → Apache Kafka → Spark Streaming → HDFS → Hive**

- A Python producer simulates patient vital readings every second.
- Records include:
  - Customer ID
  - Heart rate
  - Blood pressure
- Apache Kafka receives the continuous data stream through the `patients_vital_topic`.
- Spark Streaming consumes and processes incoming records.
- Processing timestamps are appended to the records.
- Processed data is stored in date-partitioned Snappy-compressed Parquet files on HDFS.
- Apache Hive exposes the processed data through `Patients_Vital_Info`.

### 4. Anomaly Detection & Automated Alerting
**Spark → Kafka → Python Consumer → Amazon SNS**

- Spark joins the streaming vital records with patient contact information and age-based clinical thresholds.
- Incoming readings are evaluated against the configured threshold rules.
- Abnormal readings are published to the Kafka topic `Alerts_Message`.
- A Python Kafka consumer reads the generated alert events.
- Amazon SNS delivers email notifications to subscribed recipients through the `sns-health-alert` topic.

## 🔄 End-to-End Data Flow

```text
                  PATIENT INFORMATION
                         |
                    Amazon RDS
                         |
                    Apache Sqoop
                         |
                        HDFS
                         |
                   Apache Hive
                         |
                Patients_Contact_Info
                         |
                         |
                         v
PATIENT VITALS       CLINICAL RULES
      |                    |
Python Producer       Apache HBase
      |                    |
Apache Kafka               |
      |               Apache Hive
      |                    |
Spark Streaming      Threshold_Reference_Table
      |                    |
      |____________________|
                |
          Spark Processing
                |
       Anomaly Detection
                |
          Apache Kafka
         Alerts_Message
                |
        Python Consumer
                |
          Amazon SNS
                |
        Email Notification
```

## 🛠️ Technology Stack

| Category | Technologies |
|---|---|
| Cloud Platform | AWS |
| Cloud Infrastructure | Amazon EMR |
| Relational Database | Amazon RDS, MariaDB |
| NoSQL Database | Apache HBase |
| Distributed Storage | HDFS |
| Batch Ingestion | Apache Sqoop |
| Data Processing | Apache Spark, Spark Streaming |
| Message Streaming | Apache Kafka, ZooKeeper |
| Data Querying | Apache Hive, HiveQL |
| File Format | Apache Parquet |
| Compression | Snappy |
| Programming | Python, SQL |
| Python Libraries | kafka-python, mysql-connector-python, boto3 |
| Notifications | Amazon SNS |
| Cluster Environment | AWS EMR (emr-5.30.1) |

### Environment Versions

- AWS EMR: 5.30.1
- Apache Spark: 2.4.5
- Apache Kafka: 3.9.0
- Apache Hive: 2.3.6
- Apache HBase: 1.4.13
- Apache Sqoop: 1.4.7

## 📂 Project Structure

```text
Instant-Health-Alert-System/
│
├── README.md
│
├── kafka_produce_patient_vitals.py
│
├── kafka_spark_patient_vitals.py
│
├── kafka_spark_generate_alerts.py
│
└── kafka_consume_alerts.py
```

### Script Descriptions

| Script | Description |
|---|---|
| `kafka_produce_patient_vitals.py` | Simulates patient vital readings and publishes them to Kafka every second. |
| `kafka_spark_patient_vitals.py` | Consumes Kafka messages, processes vital records, and stores them as partitioned Parquet files in HDFS. |
| `kafka_spark_generate_alerts.py` | Joins patient information and clinical thresholds with vital readings to identify abnormalities and publish alerts to Kafka. |
| `kafka_consume_alerts.py` | Consumes abnormal health events and sends email notifications through Amazon SNS. |

## ⚙️ Implementation Workflow

### Step 1: Patient Contact Data Ingestion

1. Configure Amazon RDS and establish database connectivity.
2. Install the MySQL JDBC connector.
3. Configure Apache Sqoop connectivity.
4. Import patient information into HDFS.

Example:

```bash
sqoop import \
--connect jdbc:mysql://<RDS_ENDPOINT>:3306/<DATABASE> \
--username <USERNAME> \
--password-file <PASSWORD_FILE> \
--table patients_information \
--target-dir /user/livy/patient_contact_info \
--m 1
```

5. Create the Hive database:

```sql
CREATE DATABASE IF NOT EXISTS patient_health_care;
```

6. Create the external Hive table `Patients_Contact_Info` pointing to the imported HDFS data.

### Step 2: Configure Clinical Thresholds

1. Open the HBase shell.
2. Create the `threshold_ref` table with column families:
   - `attribute`
   - `limit`
   - `alert`
3. Insert 12 reference records covering heart rate and blood pressure thresholds across the two age groups.
4. Create a Hive external table using `HBaseStorageHandler`.
5. Map HBase column families to Hive table columns.

### Step 3: Configure Kafka and Stream Vital Signs

1. Download and configure Apache Kafka.
2. Start ZooKeeper and the Kafka broker.
3. Create the Kafka topic:

```bash
kafka-topics.sh \
--create \
--topic patients_vital_topic \
--partitions 1 \
--replication-factor 1 \
--bootstrap-server localhost:9092
```

4. Install Python dependencies:

```bash
pip install kafka-python mysql-connector-python
```

5. Run the Python producer:

```bash
python kafka_produce_patient_vitals.py
```

6. Submit the Spark Streaming application:

```bash
spark-submit \
--packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.5 \
kafka_spark_patient_vitals.py
```

7. Store the processed records in date-partitioned Parquet format with Snappy compression.
8. Create the Hive external table `Patients_Vital_Info` to query the processed records.

### Step 4: Generate Health Alerts

1. Create the Kafka alert topic:

```bash
kafka-topics.sh \
--create \
--topic Alerts_Message \
--partitions 1 \
--replication-factor 1 \
--bootstrap-server localhost:9092
```

2. Submit the Spark anomaly detection application with the required Kafka, Hive, and HBase dependencies:

```bash
spark-submit \
--packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.5 \
kafka_spark_generate_alerts.py
```

3. Spark evaluates patient readings against the configured clinical thresholds.
4. Abnormal records are published to `Alerts_Message`.

### Step 5: Configure Amazon SNS Email Notifications

1. Create an SNS topic named `sns-health-alert`.
2. Create an email subscription.
3. Confirm the subscription using the verification email.
4. Install the AWS SDK for Python:

```bash
pip install boto3
```

5. Configure AWS credentials and permissions.
6. Start the alert consumer:

```bash
python kafka_consume_alerts.py
```

7. The consumer retrieves abnormal events and publishes email notifications through Amazon SNS.

## 📊 Key Features

| Feature | Implementation |
|---|---|
| Batch Ingestion | Sqoop-based patient data import |
| Real-Time Ingestion | Kafka-based vital sign streaming |
| Stream Processing | Spark Streaming |
| Clinical Reference Data | HBase |
| Data Integration | Spark joins with patient and threshold data |
| Anomaly Detection | Age-aware threshold evaluation |
| Distributed Storage | HDFS |
| Data Format | Partitioned Snappy Parquet |
| Data Querying | Apache Hive |
| Event-Driven Alerting | Kafka |
| Automated Notifications | Amazon SNS |

## 🔐 Production Hardening & Future Enhancements

The current implementation demonstrates the core batch, streaming, processing, and alerting workflow. The following improvements would strengthen its production readiness.

**1. Security & Credential Management**
- Replace hardcoded passwords with AWS Secrets Manager.
- Use IAM roles instead of static AWS credentials.
- Restrict database access through appropriate VPC security groups.
- Apply least-privilege access policies.

**2. Pipeline Reliability**
- Configure Kafka with multiple brokers for high availability.
- Implement Spark checkpointing and recovery mechanisms.
- Add retry mechanisms for Kafka consumers and SNS publishing.
- Introduce dead-letter queues for failed events.

**3. Data Quality & Schema Management**
- Standardize patient identifiers and column naming across all components.
- Validate incoming heart rate and blood pressure records.
- Ensure consistency between HDFS partition paths and Hive table definitions.
- Introduce schema validation and data quality checks.

**4. Monitoring & Observability**
- Integrate Amazon CloudWatch for infrastructure monitoring.
- Track streaming latency and processing failures.
- Monitor alert delivery success and failures.
- Introduce operational dashboards for pipeline health.

## 🎓 Learning Outcomes

Through this project, the following data engineering concepts and technologies were implemented:

- Batch data ingestion using Apache Sqoop.
- Distributed data storage using HDFS.
- Relational and NoSQL data integration using RDS and HBase.
- Real-time event ingestion using Apache Kafka.
- Stream processing using Apache Spark Streaming.
- Distributed data storage using partitioned Parquet files.
- Data querying and integration using Apache Hive.
- Event-driven architecture using Kafka and Amazon SNS.
- Python-based automation using Boto3.
- Healthcare data processing and threshold-based anomaly detection.

## ⚠️ Important Disclaimer

This project is an educational healthcare data engineering prototype using simulated patient vital signs and configurable threshold rules.

It is not a certified medical monitoring system and must not be used for clinical diagnosis, treatment decisions, or emergency medical response. Clinical thresholds require validation against appropriate medical guidelines and professional oversight before real-world deployment.

## 👨‍💻 Author

**Akshar Patel**

Healthcare Data Engineering | Big Data Analytics | AWS | Python | SQL | Apache Spark | Kafka

---

⭐ If you find this project useful, feel free to explore the repository and share your feedback.

