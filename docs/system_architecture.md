# System Architecture Document

## Insurance Customer Intelligence & MLOps Platform on Azure

| Document Information | Description |
|---|---|
| Author | Leila Barmoudeh |
| Version | 1.0 |
| Last Updated | December 24, 2026 |
| Status | Active Development |
| Architecture Type | Cloud-based Medallion Architecture |
| Platform | Microsoft Azure and Azure Databricks |

## 1. Purpose

This document describes the technical architecture of the Insurance Customer Intelligence & MLOps Platform.

The architecture is designed to support reliable data ingestion, automated data quality validation, data transformation, business intelligence, statistical modeling, machine learning, deployment, and continuous monitoring.

The platform follows a modular, scalable, testable, and maintainable design.

## 2. Architecture Objectives

- Separate raw, validated, and business-ready data.
- Ensure data quality throughout the data lifecycle.
- Support reproducible statistical and machine learning workflows.
- Enable automated testing and validation.
- Establish data lineage and traceability.
- Support modular and reusable software components.
- Enable continuous integration and deployment.
- Support responsible machine learning.
- Optimize cloud resource utilization.

## 3. High-Level System Architecture

```text
                 Insurance Data Source
                          |
                          v
                Azure Databricks Volume
                          |
                          v
                 Bronze Delta Tables
                          |
                          v
              Data Quality Framework
                          |
                          v
                 Data Quality Gate
                    /          \
                 PASS          FAIL
                   |             |
                   v             v
              Silver Layer    Issue Logging
                   |          Stop Pipeline
                   v
             dbt Transformations
                   |
                   v
               Gold Layer
                   |
          +--------+---------+
          |                  |
          v                  v
    Business Analytics   Feature Engineering
          |                  |
          v                  v
       Power BI        Model Development
                             |
                             v
                       Model Evaluation
                             |
                             v
                      MLflow Registry
                             |
                             v
                       Batch Inference
                             |
                             v
                       Model Monitoring
                             |
                             v
                    Retraining Assessment
```

GitHub, automated testing, governance, security, and workflow orchestration are cross-cutting components of the architecture.

The diagram represents the target architecture. Implementation is currently focused on Bronze ingestion and data quality validation.

## 4. Architecture Layers

### 4.1 Data Source Layer

The source layer consists of a longitudinal insurance dataset containing customer demographics, policy characteristics, claims history, and retention information.

The original dataset contains 122,935 observations and 22 source columns.

Responsibilities:

- Preserve the original source file.
- Maintain source documentation.
- Ensure reproducible data ingestion.
- Support future source integration.

### 4.2 Storage Layer

The current implementation uses a Unity Catalog managed volume and managed Delta tables with default catalog storage.

Responsibilities:

- Store raw source files.
- Store structured Delta tables.
- Support table versioning.
- Enable controlled data access.
- Maintain separation between processing layers.

An explicitly configured Azure Data Lake Storage Gen2 integration may be evaluated in a later development phase.

### 4.3 Bronze Layer

The Bronze layer preserves the original source data with minimal transformation.

Responsibilities:

- CSV ingestion.
- Source structure validation.
- Raw data preservation.
- Technical metadata generation.
- Delta table creation.
- Idempotency validation.

All original source columns are initially stored as strings to avoid uncontrolled type inference.

Technical metadata includes:

- Source file name.
- Source file path.
- Ingestion timestamp.

### 4.4 Data Quality Layer

The data quality framework evaluates source data before transformation into the Silver layer.

Quality dimensions:

- Completeness.
- Uniqueness.
- Validity.
- Consistency.
- Accuracy.
- Timeliness.

Validation components include:

- Source structure validation.
- Missing value detection.
- Duplicate detection.
- Composite key validation.
- Data contract validation.
- Data type validation.
- Domain validation.
- Numerical range validation.
- Cross-column business rules.
- Longitudinal consistency checks.

The consolidated data quality gate will prevent downstream processing when critical validation rules fail.

Accuracy against external reference data cannot currently be independently established. Timeliness monitoring will be simulated using historical data.

### 4.5 Silver Layer

The Silver layer will contain cleaned, standardized, and validated insurance data.

Responsibilities:

- Explicit data type conversion.
- Data standardization.
- Missing value handling.
- Business rule enforcement.
- Duplicate management.
- Post-conversion key validation.
- Data quality reporting.
- Preparation of analysis-ready datasets.

The Bronze layer will remain unchanged during Silver transformations.

### 4.6 Gold Layer

The Gold layer will contain business-oriented analytical data models.

Responsibilities:

- Customer retention metrics.
- Claims analysis.
- Customer segmentation.
- Business KPI calculations.
- Dimensional data modeling.
- Dashboard-ready datasets.
- Analytical feature preparation.

A dimensional modeling approach will be evaluated for business intelligence requirements.

## 5. Unity Catalog Architecture

The project uses a dedicated Unity Catalog catalog:

```text
insurance_intelligence
    |
    |-- bronze
    |   |-- raw_insurance_data (Managed Volume)
    |   |-- insurance_raw (Delta Table)
    |
    |-- silver
    |
    |-- gold
    |
    |-- ml
    |
    |-- monitoring
```

| Schema | Responsibility | Status |
|---|---|---|
| bronze | Raw data and ingestion | In use |
| silver | Validated and transformed data | Created |
| gold | Business-oriented data models | Created |
| ml | Machine learning artifacts and outputs | Created |
| monitoring | Data and model quality results | Created |

The current Bronze Delta table is:

```text
insurance_intelligence.bronze.insurance_raw
```

## 6. Data Engineering Architecture

Azure Databricks and PySpark provide the current data processing environment.

The planned data engineering workflow consists of:

1. Source data ingestion.
2. Bronze Delta table creation.
3. Automated data quality validation.
4. Data quality gate execution.
5. Silver transformation.
6. dbt-based SQL transformations.
7. Gold analytical model creation.
8. Publication of business-ready datasets.

Databricks Jobs will be evaluated for automated workflow orchestration.

The current ingestion implementation supports repeated execution of the initial source snapshot without overwriting the existing Bronze table.

Incremental ingestion, concurrent execution, and new source version handling require further implementation.

## 7. Statistical Modeling and Machine Learning Architecture

The machine learning component will focus on predicting customer non-renewal risk.

### 7.1 Feature Engineering

Planned feature categories include:

- Customer demographics.
- Policy characteristics.
- Customer seniority.
- Historical claims.
- Insurance coverage.
- Historical customer behavior.

Feature engineering will consider the availability of information at prediction time to prevent data leakage.

### 7.2 Model Development

Candidate modeling approaches include:

- Logistic regression.
- Regularized statistical models.
- Random forest.
- Gradient boosting.
- Longitudinal statistical models.

### 7.3 Model Evaluation

The evaluation framework will consider:

- Temporal validation.
- ROC-AUC.
- Precision-recall AUC.
- Precision and recall.
- Probability calibration.
- Model interpretability.
- Fairness assessment.
- Business relevance.

Model selection will consider both predictive performance and operational suitability.

## 8. MLOps Architecture

MLflow is planned for experiment tracking and model lifecycle management.

Responsibilities:

- Experiment tracking.
- Hyperparameter logging.
- Model performance logging.
- Model artifact management.
- Model versioning.
- Model registration.
- Reproducibility.
- Model comparison.

The planned model lifecycle is:

```text
Feature Engineering
        |
        v
Model Training
        |
        v
Experiment Tracking
        |
        v
Model Evaluation
        |
        v
Model Approval
        |
        v
Model Registration
        |
        v
Batch Deployment
        |
        v
Monitoring
        |
        v
Retraining Assessment
```

Models will only be promoted after satisfying defined evaluation and quality requirements.

## 9. Deployment Architecture

The initial deployment strategy will use batch inference rather than real-time model serving.

Planned responsibilities:

- Scheduled prediction generation.
- Loading approved model versions.
- Feature validation before inference.
- Customer-level risk scoring.
- Prediction storage in Delta tables.
- Integration with analytical dashboards.
- Prediction lineage and model version tracking.

Real-time model serving is outside the initial implementation scope.

## 10. Monitoring Architecture

The monitoring framework will cover both data quality and model performance.

### Data Monitoring

- Missing value rates.
- Schema changes.
- Duplicate records.
- Business rule violations.
- Data distribution changes.
- Ingestion failures.

### Model Monitoring

- Feature drift.
- Prediction drift.
- Model performance degradation.
- Probability calibration.
- Fairness indicators.
- Retraining requirements.

Monitoring results will be stored in the dedicated monitoring schema.

Because the source dataset is historical, production monitoring scenarios will initially be simulated.

## 11. Business Intelligence Architecture

Power BI is planned as the business intelligence and visualization layer.

Potential dashboards include:

- Customer retention overview.
- Customer churn risk analysis.
- Claims analysis.
- Customer segmentation.
- Insurance portfolio performance.
- Data quality monitoring.
- Model performance monitoring.

Dashboards will consume approved analytical datasets rather than directly accessing raw source data.

## 12. Testing Architecture

Testing is integrated throughout the system lifecycle.

| Testing Layer | Planned Approach |
|---|---|
| Data ingestion | Source and structure validation |
| Data quality | Automated validation rules |
| Data transformation | Schema and business rule tests |
| SQL transformations | dbt tests |
| Python components | pytest |
| Machine learning | Model validation and leakage tests |
| Integration | Cross-component testing |
| Deployment | Batch inference validation |
| End-to-end | Complete pipeline execution |

Critical failures will prevent downstream execution.

Testing requirements are documented in `test_strategy.md`.

## 13. CI/CD Architecture

GitHub is used for version control and project documentation.

The planned CI/CD workflow includes:

```text
Code Development
       |
       v
Git Commit
       |
       v
GitHub Repository
       |
       v
GitHub Actions
       |
       v
Automated Testing
       |
       v
Quality Gate
       |
       v
Approved Deployment
```

Direct GitHub integration with Azure Databricks is subject to organizational access and security requirements.

## 14. Security and Governance

The architecture incorporates the following security and governance principles:

- Least-privilege access.
- Controlled access to data and compute resources.
- Separation of data processing layers.
- Protection of credentials and secrets.
- Data lineage and traceability.
- Responsible handling of customer-level data.
- Version-controlled source code.
- Reproducible analytical workflows.

Raw data, credentials, access tokens, and confidential information must not be committed to GitHub.

## 15. Cost Management

The project follows a cost-aware cloud development strategy.

Current and planned practices include:

- Using serverless compute for interactive development.
- Avoiding unnecessary persistent compute resources.
- Minimizing repeated data processing.
- Combining data quality checks into aggregated Spark operations.
- Evaluating SQL warehouse requirements before provisioning.
- Monitoring cloud resource consumption.
- Reviewing compute requirements before automated deployment.

Cloud costs and resource usage remain subject to the Azure subscription configuration and organizational policies.

## 16. Architecture Decision Records

| ID | Decision | Rationale | Status |
|---|---|---|---|
| ADR-001 | Use Azure Databricks | Cloud-based data processing and analytics | Implemented |
| ADR-002 | Use Medallion Architecture | Separation of processing layers | Implemented structurally |
| ADR-003 | Use Delta Lake | Reliable storage and table versioning | Implemented |
| ADR-004 | Use Unity Catalog | Centralized data organization and governance capabilities | Implemented |
| ADR-005 | Preserve source columns as strings in Bronze | Avoid uncontrolled type inference | Implemented |
| ADR-006 | Use explicit data contracts | Controlled type conversion and validation | Implemented |
| ADR-007 | Use reusable data quality functions | Maintainability and scalability | In progress |
| ADR-008 | Use dbt for SQL transformations | Modular transformations and testing | Planned |
| ADR-009 | Use MLflow | Experiment tracking and model lifecycle management | Planned |
| ADR-010 | Use batch inference | Reduce initial deployment complexity | Planned |
| ADR-011 | Use GitHub Actions | Automated testing and CI/CD | Planned |
| ADR-012 | Use Power BI | Business intelligence and decision support | Planned |
| ADR-013 | Use managed catalog storage initially | Reduce initial infrastructure complexity | Implemented |
| ADR-014 | Follow a Databricks-first development approach | Develop practical cloud engineering experience | Implemented |

## 17. Current Implementation Status

| Component | Status |
|---|---|
| Azure Databricks environment | Completed |
| Unity Catalog creation | Completed |
| Medallion schema creation | Completed |
| Managed volume creation | Completed |
| Raw dataset ingestion | Completed |
| Bronze Delta table | Completed |
| Initial ingestion idempotency test | Passed |
| Data quality framework | In progress |
| Data contract | Implemented |
| Data type validation functions | Implemented |
| Validity checks | In progress |
| Silver transformations | Planned |
| dbt integration | Planned |
| Gold analytical models | Planned |
| Machine learning | Planned |
| MLflow integration | Planned |
| CI/CD | Planned |
| Batch deployment | Planned |
| Monitoring | Planned |
| Power BI | Planned |

## 18. Future Architecture Enhancements

Potential future improvements include:

- Incremental data ingestion.
- External Azure Data Lake Storage Gen2 integration.
- Configuration-driven pipeline execution.
- Centralized logging.
- Automated data quality dashboards.
- Infrastructure as Code.
- Environment separation for development, testing, and production.
- Automated model retraining.
- Advanced model governance.
- Real-time inference where justified by business requirements.

## 19. Related Documents

- [Project Charter](project_charter.md)
- [Business Requirements](business_requirements.md)
- [Technical Requirements](technical_requirements.md)
- [Test Strategy](test_strategy.md)

## 20. Document Maintenance

This document will be updated as new architecture components are implemented, validated, and integrated.
