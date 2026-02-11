# 🏦 Production Banking Fraud Detection Pipeline

## 📌 Project Overview

This project demonstrates a **production‑grade end‑to‑end data engineering pipeline** for detecting fraudulent banking transactions using **PySpark, Delta Lake, and Medallion Architecture (Bronze → Silver → Gold)**.

The pipeline ingests raw transaction data, performs scalable data transformations, applies fraud detection logic, and produces optimized analytics‑ready Delta tables suitable for reporting, dashboards, and downstream machine learning.

---

## 🏗️ Architecture Diagram

**Medallion Architecture Layers**

* **Bronze Layer** → Raw ingested banking transaction data
* **Silver Layer** → Cleaned, validated, and enriched transaction dataset
* **Gold Layer** → Fraud detection results and business‑ready aggregates

*Data Flow:*

Raw Source → Bronze Delta Tables → Data Cleaning & Validation → Silver Delta Tables → Fraud Rules & Aggregations → Gold Fraud Tables → BI / Reporting

> You can place an architecture image here later: `docs/architecture.png`

---

## 🛠️ Tech Stack

**Languages & Frameworks**

* Python
* PySpark (Spark SQL, DataFrame API)

**Data Storage & Processing**

* Delta Lake
* Medallion Architecture (Bronze, Silver, Gold)

**Data Engineering Concepts**

* ETL / ELT Pipelines
* Incremental Processing
* Table Optimization & VACUUM
* Data Quality & Validation
* Partitioning & Performance Tuning

**Environment**

* Local Spark Environment (Windows)
* Virtual Environment (venv)
* Git & GitHub for version control

---

## ▶️ How to Run the Project

### 1. Clone the repository

```bash
git clone https://github.com/shabnamkhan04/production-banking-pipeline.git
cd production-banking-pipeline
```

### 2. Create and activate virtual environment

```bash
python -m venv spark_env
spark_env\Scripts\activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Run the production pipeline

```bash
python scripts/production_banking_pipeline.py
```

### 5. Output

* Bronze, Silver, and Gold **Delta tables** created locally
* Fraud detection **Gold table optimized and vacuumed**
* Pipeline completes with production‑style logging

---

## 📊 Business Impact

This project simulates a **real banking fraud analytics platform** and demonstrates:

* ⚡ **Scalable fraud detection** on large transaction datasets using Spark
* 🧹 **Reliable data quality & transformation layers** via Medallion architecture
* 🚀 **Optimized Delta Lake storage** for fast analytics and reporting
* 📉 **Reduced investigation time** through curated Gold fraud tables
* 🏦 **Production‑ready design** aligned with real enterprise data engineering systems

This showcases strong capabilities in:

* Building **end‑to‑end data pipelines**
* Working with **big data technologies**
* Designing **analytics‑ready data models**
* Applying **real‑world banking use cases**

---

## 📁 Project Structure

```
production-banking-pipeline/
│
├── scripts/
│   └── production_banking_pipeline.py
│
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── docs/
│   └── architecture.png   (add later)
│
├── requirements.txt
├── README.md
└── .gitignore
```

---

## 👩‍💻 Author

**Shabnam Khan**
Data Engineer | PySpark | Azure | SQL | Delta Lake
GitHub: [https://github.com/shabnamkhan04](https://github.com/shabnamkhan04)

---

## ⭐ If you found this useful

Please consider **starring the repository** to support the project and make it visible to recruiters.
