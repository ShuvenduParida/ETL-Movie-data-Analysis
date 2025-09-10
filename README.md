# 🎬 AWS Data Quality & Analytics Project – IMDB Movie Data

![AWS](https://img.shields.io/badge/AWS-Glue%20|%20Lambda%20|%20Athena%20|%20QuickSight-orange?logo=amazonaws)
![Python](https://img.shields.io/badge/Python-3.x-blue?logo=python)
![Status](https://img.shields.io/badge/Status-Completed-brightgreen)
![License](https://img.shields.io/badge/License-MIT-lightgrey)

This project demonstrates an **end-to-end Data Quality & Analytics pipeline on AWS**, built using **Glue, Lambda, Athena, EventBridge, SNS, and QuickSight**.  
It ingests IMDB movie dataset, performs ETL & quality checks, and visualizes insights in interactive dashboards.

---

## 📑 Table of Contents
- [📌 Architecture Overview](#-architecture-overview)
- [🛠️ Tech Stack](#️-tech-stack)
- [📂 Project Structure](#-project-structure)
- [🚀 How It Works](#-how-it-works)
- [📊 Sample Dashboard](#-sample-dashboard)
- [📬 Notifications](#-notifications)
- [⚡ Getting Started](#-getting-started)
- [🌟 Future Improvements](#-future-improvements)
- [👨‍💻 Author](#-author)

---

## 📌 Architecture Overview

![Architecture Diagram](docs/architecture_diagram.png)

**Workflow:**
1. **Data Ingestion** – IMDB dataset uploaded into **Amazon S3**.
2. **Schema Discovery** – AWS **Glue Crawler** scans the dataset and stores metadata in **Glue Data Catalog**.
3. **ETL Processing** – AWS **Glue Job** (`glue_job_script.py`) cleans and transforms data (e.g., parsing dates, fixing gross, runtime).
4. **Data Quality Checks** – Queries in **Athena**, triggered by **Lambda**, validate fields (e.g., missing ratings, invalid years).
5. **Orchestration** – **EventBridge Rule** triggers pipeline, and **SNS** sends notifications on quality check results.
6. **Visualization** – Clean dataset connected to **QuickSight** dashboards.

---

## 🛠️ Tech Stack

- **AWS Glue** – ETL jobs & crawler  
- **AWS Lambda** – Data quality checks with Athena  
- **Amazon Athena** – Querying S3-based data  
- **Amazon S3** – Data lake storage  
- **Amazon EventBridge** – Workflow orchestration  
- **Amazon SNS** – Email alerts for DQ checks  
- **Amazon QuickSight** – BI & dashboards  
- **Python** – ETL & Lambda scripts  

---

## 📂 Project Structure


aws-data-quality-project/
│
├── etl/
│ ├── glue_job_script.py # AWS Glue ETL job
│ ├── requirements.txt # Extra Python libs
│
├── lambda/
│ ├── athena_query_lambda.py # Lambda for Athena queries
│ ├── requirements.txt
│
├── infrastructure/
│ ├── eventbridge_rule.json # EventBridge rule config
│ ├── sns_topic.tf # SNS infra (Terraform/CloudFormation)
│ ├── glue_crawler.json # Exported Glue crawler config
│ ├── athena_table.sql # Athena CREATE TABLE scripts
│
├── quicksight/
│ ├── dashboard_screenshots/ # QuickSight dashboard images
│ └── dashboard_notes.md # Notes on dashboards
│
├── docs/
│ ├── architecture_diagram.png # Project architecture
│ └── README.md # Full project writeup
│
└── .gitignore


---

## 🚀 How It Works

1. **Data Ingestion**  
   - Raw IMDB data placed in **S3**.  
   - Glue crawler infers schema & creates a table in Data Catalog.

2. **ETL (Glue Job)**  
   - Cleans and transforms:  
     - `Released_Year` → Integer/Date  
     - `Runtime` → Minutes (integer)  
     - `Gross` → Numeric (strip `$` and `,`)  
   - Stores results in curated S3 bucket.

3. **Data Quality Validation**  
   - Lambda triggers **Athena SQL queries** like:
     ```sql
     SELECT Series_Title, Released_Year, IMDB_Rating
     FROM imdb_movies_rating
     WHERE IMDB_Rating IS NULL OR Released_Year = '';
     ```
   - Failures sent as **SNS notifications**.

4. **Automation**  
   - **EventBridge Rule** schedules pipeline run.  
   - Glue ETL → Lambda → Athena → SNS → QuickSight.

5. **Visualization**  
   - QuickSight dashboards for:  
     - Top-rated movies 🎥  
     - Rating distribution ⭐  
     - Genre breakdown 🎭  
     - Yearly trends 📈  

---

## 📊 Sample Dashboard

![QuickSight Dashboard](quicksight/dashboard_screenshots/sample.png)

---

## 📬 Notifications

- Data quality failures trigger **SNS email alerts** with details of invalid records.  
- Example alert: *"10 records found with missing IMDB ratings."*

---

## ⚡ Getting Started

### Prerequisites
- AWS Account with Glue, Lambda, Athena, S3, QuickSight, SNS access  
- IAM roles for Glue/Lambda with proper permissions  
- Python 3.x  

### Setup
1. Clone repo:
   ```bash
   git clone https://github.com/<your-username>/aws-data-quality-project.git
   cd aws-data-quality-project


