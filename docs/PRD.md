# Product Requirements Document (PRD)
# CemAI Data Pipelines

## 1. Introduction & Vision

### 1.1. Vision Statement

The CemAI data pipelines are the **single source of truth** for all plant operations. Their purpose is to deliver a continuous, high-volume stream of clean, reliable, and timely data from on-premise systems to the Google Cloud Platform. This rock-solid data foundation is what enables the agent swarm's intelligence and powers the real-time insights in the operator's Control Tower.

### 1.2. Problem Statement

Raw data from industrial systems (like SCADA and historians) is often noisy, inconsistent, and siloed. Without a robust and centralized processing layer, the AI agents would be operating on poor-quality information, leading to flawed decisions. Furthermore, the platform requires data to be available in two distinct forms: a large-scale historical repository for analytics and a low-latency operational hub for real-time dashboards. These pipelines must serve both needs efficiently.

## 2. Goals & Success Metrics

### 2.1. System Goals

* **Reliability:** Ensure no data is lost during ingestion and processing, with pipelines operating 24/7.
* **Data Quality:** Guarantee that the data delivered to the lakehouse and operational database is clean, structured, and validated.
* **Timeliness:** Minimize the latency between an event occurring at the plant and the data being available for analysis in the cloud.
* **Scalability:** The pipelines must be able to handle fluctuating data volumes without manual intervention.

### 2.2. Success Metrics

* **End-to-End Latency:** The time from sensor event to data availability in BigQuery will be less than 30 seconds.
* **Data Integrity:** The system must achieve exactly-once processing guarantees to prevent data duplication or loss.
* **Data Quality Score:** < 0.1% of incoming records will be sent to the dead-letter queue due to validation failures.
* **Uptime:** All streaming pipelines will maintain 99.9% uptime.

## 3. Architectural Principles

* **Streaming First:** For real-time operational data, streaming pipelines are the default, ensuring the freshest possible data for the AI agents. Batch processing will be used for historical loads and periodic aggregations.
* **Decoupled & Asynchronous:** On-premise systems will be decoupled from cloud processing using **Cloud Pub/Sub**. This ensures that an issue in the cloud pipeline does not impact the on-premise systems, and data is not lost if a downstream component is temporarily unavailable.
* **Schema Enforcement:** All data must be validated against a strict, predefined schema before being loaded into the data warehouse.
* **Data Quality as a Feature:** Data validation, error handling, and monitoring are not afterthoughts; they are core requirements of the pipeline's logic.

## 4. Pipeline Requirements

### Epic 1: Real-time OT Data Ingestion Pipeline (Historian-to-BigQuery)

This is the main artery carrying live data from the plant to the cloud.

* **Requirement 1.1: Source Connectivity**
    * The pipeline must be able to consume data published from on-premise systems (e.g., a Manufacturing Connect component or MQTT broker) that are connected to the plant's Historian and SCADA systems.
* **Requirement 1.2: Ingestion Mechanism**
    * The pipeline will subscribe to a central **Cloud Pub/Sub** topic where the on-premise systems publish sensor data as JSON messages.
* **Requirement 1.3: Processing Logic (Cloud Dataflow)**
    * A streaming **Cloud Dataflow** pipeline, built with the Apache Beam SDK, will perform the core processing. The pipeline logic must include the following steps:
        1. Read JSON messages from the Pub/Sub subscription.
        2. Parse and validate the message structure.
        3. Transform data types (e.g., strings to numeric, Unix timestamps to ISO-8601).
        4. Enrich records with static metadata where applicable.
* **Requirement 1.4: Data Sink**
    * The processed, validated records must be streamed directly into a central **BigQuery** table for immutable, long-term storage.

### Epic 2: The Operational Data Hub Pipeline (BigQuery-to-AlloyDB)

This specialized pipeline feeds the high-performance database that powers the real-time UI.

* **Requirement 2.1: Purpose**
    * This pipeline's sole function is to populate the `real_time_kpis` table in **AlloyDB** to serve low-latency queries from the Looker dashboard. This two-tiered data architecture (BigQuery for analytics, AlloyDB for operations) is a deliberate choice to optimize performance for both use cases.
* **Requirement 2.2: Processing Logic (Cloud Dataflow)**
    * A **Cloud Dataflow** pipeline will run on a schedule (e.g., every 1 minute).
    * The pipeline will read the most recent aggregated KPI data from BigQuery.
    * It will then perform an "upsert" operation into the target AlloyDB table, ensuring the dashboard always has the latest values.

### Epic 3: Data Quality & Governance

* **Requirement 3.1: Error Handling**
    * Any data record that fails parsing or validation in a Dataflow pipeline must not be dropped. It must be sent to a separate **Pub/Sub** "dead-letter" topic for later inspection and reprocessing.
* **Requirement 3.2: Monitoring and Alerting**
    * The pipelines must be integrated with **Cloud Monitoring**. Dashboards must be created to visualize key pipeline metrics, including data volume (throughput), latency, and error counts.
    * Alerts must be configured to notify the development team of any significant anomalies, such as a sudden drop in data volume or a spike in validation errors.

## 5. Non-Functional Requirements

* **Performance:** The streaming pipeline must autoscale via Dataflow to handle the full throughput of sensor data from the plant without causing processing backlogs.
* **Security:** Dataflow jobs must run using dedicated, least-privilege IAM service accounts. All data must be encrypted both in transit and at rest.
* **Cost:** The pipelines should be cost-efficient. Dataflow's serverless nature helps ensure that we only pay for the processing resources we use.

## 6. Out of Scope

* The on-premise software responsible for publishing data to Pub/Sub.
* The creation of machine learning models (this is handled by data scientists using the data produced by these pipelines).
* Historical data back-filling beyond the initial bulk load.
