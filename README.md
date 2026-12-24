# Azure--insurance-intelligence-MLOPs
An end-to-end insurance customer intelligence and MLOps platform on Azure, integrating dbt, MLflow, statistical modeling, automated testing, CI/CD, model deployment and quality assurance.

## 1. Project Overview

This project aims to develop an end-to-end, cloud-based customer intelligence and machine learning platform for the insurance industry using Microsoft Azure and Azure Databricks.
The platform is designed to integrate data engineering, automated data quality validation, business intelligence, statistical modeling, machine learning, and MLOps within a scalable and maintainable architecture.
The project follows industry-oriented software engineering practices, with an emphasis on reproducibility, automated testing, modularity, data governance, and reliable decision-making.

## 2. Business Objectives

- Identify customers at risk of non-renewal.
- Understand the factors associated with customer churn.
- Support data-driven customer retention strategies.
- Improve data quality and reliability.
- Develop reproducible and automated data pipelines.
- Build predictive models for customer churn.
- Provide actionable business insights through interactive dashboards.
- Establish model monitoring and retraining workflows.

## 3. Dataset

The project uses a real-world longitudinal insurance dataset from a Spanish insurance portfolio.

| Characteristic | Description |
|---|---|
| Observations | 122,935 |
| Unique customers | 40,284 |
| Original variables | 22 |
| Observation period | 2010–2014 |
| Insurance products | Motor and homeowners insurance |
| Target variable | Retention |
| Data structure | Longitudinal customer-level data |

The dataset includes customer demographics, insurance policy characteristics, claims history, insured capital, payment methods, and customer retention information.

**Data source:**

- Dataset: https://doi.org/10.17632/vfchtm5y7j.1
- Associated publication: https://doi.org/10.1016/j.dib.2021.107639

The raw dataset is not included in this repository.

## 4. System Architecture

The platform follows a Medallion Architecture with Bronze, Silver, and Gold layers.

```text
Raw Insurance Dataset
          |
          v
Azure Databricks / Unity Catalog
          |
          v
Bronze Layer - Raw Data Ingestion
          |
          v
Automated Data Quality Framework
          |
          v
Data Quality Gate
          |
          v
Silver Layer - Cleaned and Validated Data
          |
          v
Gold Layer - Business Data Models
          |
          +-----------------------+
          |                       |
          v                       v
Business Intelligence      Feature Engineering
     Power BI                     |
                                  v
                         Statistical Modeling
                                  |
                                  v
                           Machine Learning
                                  |
                                  v
                          MLflow / MLOps
                                  |
                                  v
                           Batch Deployment
                                  |
                                  v
                         Monitoring & Retraining
```

The architecture is being implemented incrementally. Components beyond the current implementation stage represent the planned architecture.

## 5. Technology Stack

| Technology | Purpose | Status |
|---|---|---|
| Microsoft Azure | Cloud infrastructure | In use |
| Azure Databricks | Data processing and analytics | In use |
| Unity Catalog | Data organization and governance | In use |
| Delta Lake | Reliable table storage and versioning | In use |
| Python | Data processing and machine learning | In use |
| PySpark | Distributed data processing | In use |
| SQL | Data querying and transformation | In use |
| GitHub | Version control | In use |
| dbt | Data transformation and testing | Planned |
| MLflow | Experiment tracking and model management | Planned |
| Scikit-learn | Predictive modeling | Planned |
| XGBoost | Predictive modeling | Planned |
| pytest | Automated software testing | Planned |
| GitHub Actions | CI/CD | Planned |
| Power BI | Business intelligence | Planned |
| Databricks Jobs | Workflow orchestration | Planned |

## 6. Data Architecture

The Unity Catalog environment is organized as follows:

```text
insurance_intelligence
    |
    |-- bronze
    |-- silver
    |-- gold
    |-- ml
    |-- monitoring
```

### Bronze Layer

- Original source data preservation.
- Raw CSV ingestion.
- Source structure validation.
- Technical metadata generation.
- Delta table creation.
- Ingestion idempotency testing.

### Silver Layer — Planned

- Explicit data type conversion.
- Data cleaning and standardization.
- Business rule validation.
- Data transformation.
- Validated customer-level data.

### Gold Layer — Planned

- Business-oriented data models.
- Customer segmentation.
- Customer retention metrics.
- Analytical datasets.
- Business intelligence integration.

## 7. Automated Data Quality Framework

A reusable data quality framework is being developed to validate data before downstream transformation.

The framework addresses six data quality dimensions:

- Completeness
- Uniqueness
- Validity
- Consistency
- Accuracy
- Timeliness

### Current Implementation

| Component | Status |
|---|---|
| Data quality configuration | Implemented |
| Data profiling | Implemented |
| Missing value detection | Implemented |
| Completeness assessment | Implemented |
| Exact duplicate detection | Implemented |
| Composite key validation | Implemented |
| Data contract definition | Implemented |
| Data type validation | Implemented |
| Domain validation | In progress |
| Numerical range validation | In progress |
| Business rule validation | Planned |
| Longitudinal consistency checks | Planned |
| Consolidated quality report | Planned |
| Automated quality gate | Planned |
| Quality monitoring | Planned |

The framework is designed to separate validation rules from reusable validation functions.

## 8. Testing and Validation

Testing is integrated into the development process to improve reliability and reproducibility.

### Verified Bronze Ingestion Results

| Test | Result |
|---|---|
| Source row count validation | PASSED |
| Source column count validation | PASSED |
| Required column validation | PASSED |
| Metadata structure validation | PASSED |
| Delta table creation | PASSED |
| Persisted table validation | PASSED |
| Ingestion idempotency | PASSED |
| Row count consistency | PASSED |
| Delta table version consistency | PASSED |

### Idempotency Test Results

| Metric | Before | After |
|---|---:|---:|
| Row count | 122,935 | 122,935 |
| Delta table version | 0 | 0 |

The repeated ingestion operation did not introduce additional records or modify the existing Delta table version.

Data quality functions have been implemented incrementally. Their complete validation results will be documented separately.

### Planned Testing

- Unit testing
- Integration testing
- Schema testing
- Business rule testing
- Regression testing
- Data leakage testing
- Model validation
- End-to-end pipeline testing
- Automated CI/CD quality gates

## 9. Machine Learning Strategy — Planned

The predictive modeling component will focus on customer non-renewal risk.

Candidate approaches include:

- Logistic regression
- Regularized statistical models
- Tree-based machine learning
- Gradient boosting
- Longitudinal statistical modeling

The modeling workflow will consider:

- Temporal data splitting
- Class imbalance
- Feature availability at prediction time
- Data leakage prevention
- Model discrimination
- Probability calibration
- Model interpretability
- Fairness assessment
- Model drift detection

MLflow will be used for experiment tracking, model versioning, and model lifecycle management.

## 10. Project Roadmap

- [x] Project planning and requirements documentation
- [x] Azure Databricks environment setup
- [x] Unity Catalog configuration
- [x] Medallion schema creation
- [x] Raw data ingestion
- [x] Bronze Delta table creation
- [x] Ingestion idempotency testing
- [ ] Complete data quality framework
- [ ] Silver layer transformation
- [ ] dbt integration
- [ ] Gold layer development
- [ ] Data warehouse modeling
- [ ] Feature engineering
- [ ] Statistical modeling
- [ ] Machine learning development
- [ ] MLflow integration
- [ ] Automated software testing
- [ ] CI/CD implementation
- [ ] Batch model deployment
- [ ] Model monitoring and retraining
- [ ] Power BI dashboard development

## 11. Repository Structure

The repository currently contains the following project documentation:

```text
azure-insurance-intelligence-mlops/
    |
    |-- docs/
    |   |-- project_charter.md
    |   |-- business_requirements.md
    |   |-- technical_requirements.md
    |   |-- test_strategy.md
    |
    |-- .gitignore
    |-- README.md
```

Additional source code, notebooks, configuration files, tests, and deployment workflows will be added as the project progresses.

## 12. Engineering Principles

- Data quality by design
- Configuration-driven development
- Modular and reusable components
- Automated testing
- Reproducibility
- Data lineage and traceability
- Responsible machine learning
- Cost-aware cloud development
- Maintainability and scalability

## 13. Project Status

**Active Development**

Current milestone: Bronze data ingestion and automated data quality framework development.

Last updated: December 24, 2026.

## 14. Author

**Leila Barmoudeh, PhD in Statistics**

Postdoctoral Researcher — Statistics and Data Science

University of Bergen, Norway

Research and professional interests:

- Data Science and Analytics
- Statistical Modeling
- Machine Learning
- Data Engineering
- Artificial Intelligence
- MLOps
- Cloud-based Analytics
