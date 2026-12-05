# Project Charter

## Insurance Customer Intelligence & MLOps Platform on Azure

## 1. Executive Summary

This project aims to design, develop, test, and deploy an end-to-end insurance customer intelligence and machine learning platform on Azure.

The platform integrates data engineering, analytics engineering, statistical modeling, machine learning, automated testing, MLOps, and business intelligence to support reliable customer retention decisions.

The project follows industry-oriented software engineering, data governance, quality assurance, and model lifecycle management practices.

## 2. Business Background

Customer retention is an important business objective in the insurance industry. Customer churn can lead to revenue loss, increased acquisition costs, and reduced customer lifetime value.

Insurance companies can use historical customer information, policy characteristics, and claims data to identify customers at risk of not renewing their insurance contracts.

However, reliable predictions require more than an accurate machine learning model. They depend on reliable data pipelines, validated transformations, reproducible model training, automated testing, controlled deployment, and continuous monitoring.

## 3. Business Problem

How can an insurance company identify customers at risk of not renewing their insurance policies through a reliable, automated, and production-oriented data and machine learning platform?

## 4. Business Objectives

- Understand customer retention and churn patterns.
- Identify factors associated with insurance policy non-renewal.
- Estimate customer-level churn probabilities.
- Support proactive customer retention strategies.
- Improve data reliability and decision-making.
- Reduce operational risks through automated quality assurance.
- Enable reproducible and traceable analytical processes.

## 5. Dataset

The project uses historical insurance customer data from a real Spanish insurance portfolio.

| Attribute | Description |
|---|---|
| Customers | 40,284 |
| Observations | 122,935 |
| Observation period | 2010–2014 |
| Data structure | Longitudinal |
| Insurance products | Motor and homeowners insurance |
| Customer identifier | PolID |
| Time variable | year |
| Outcome variable | Retention |
| Source format | CSV |
| License | CC BY 4.0 |

The proposed churn outcome is defined as:

Churn = 1 − Retention

The exact renewal definition, prediction horizon, and availability of predictors at the prediction date must be validated before model training.

The original dataset will be preserved without modification.

## 6. Project Scope

### 6.1 Data Engineering

- Data ingestion into Azure Databricks.
- Delta Lake storage.
- Bronze, Silver, and Gold architecture.
- Schema validation.
- Incremental data processing.
- Data pipeline orchestration.

### 6.2 Analytics Engineering

- SQL-based data transformations using dbt.
- Staging and intermediate models.
- Dimensional data modeling.
- Fact and dimension tables.
- Data lineage and documentation.
- Reusable analytical and machine learning datasets.

### 6.3 Data Quality

- Automated data profiling.
- Missing value assessment.
- Duplicate detection.
- Primary and foreign key validation.
- Schema and data type validation.
- Business rule validation.
- Temporal consistency checks.
- Automated data quality reporting.

### 6.4 Statistical Modeling and Machine Learning

- Exploratory data analysis.
- Feature engineering.
- Logistic regression.
- Regularized logistic regression.
- Gradient boosting models.
- Longitudinal statistical modeling.
- Discrete-time survival analysis.
- Hyperparameter optimization.
- Model calibration.
- Model interpretability.
- Temporal model validation.

Advanced statistical models will be introduced after the baseline pipeline is operational.

### 6.5 MLOps

- Automated model training.
- MLflow experiment tracking.
- Model artifact management.
- Model registration and versioning.
- Automated model validation.
- Model deployment in an Azure demonstration environment.
- Batch inference.
- Model monitoring.
- Data drift detection.
- Model performance monitoring.
- Controlled model retraining.
- Model rollback procedures.

### 6.6 Testing and Quality Assurance

- Test strategy and test planning.
- Risk-based testing.
- Automated dbt tests.
- Python unit testing with pytest.
- Integration testing.
- Regression testing.
- End-to-end testing.
- Model validation testing.
- Data leakage testing.
- Acceptance testing.
- Defect management.
- Automated test reporting.
- Quality gates and release criteria.

### 6.7 DevOps and CI/CD

- Git-based version control.
- GitHub repository management.
- Automated testing through GitHub Actions.
- Continuous integration.
- Controlled continuous delivery.
- Environment configuration management.
- Deployment validation.

### 6.8 Business Intelligence

- Power BI dashboards.
- Customer retention KPIs.
- Customer segmentation.
- Churn risk visualization.
- Claims analysis.
- Model performance reporting.
- Data quality monitoring dashboards.

### 6.9 Data Governance and Security

- Data lineage.
- Metadata management.
- Dataset attribution and licensing compliance.
- Secure credential management.
- Role-based access control where supported.
- Reproducibility and auditability.
- Responsible use of customer data.
- Model fairness assessment.

## 7. Out of Scope

- Integration with live insurance company systems.
- Automated decisions about insurance eligibility or pricing.
- Direct customer communication.
- Demonstration of regulatory compliance certification.
- Large-scale enterprise infrastructure.
- Real-time model serving in the initial release.

Real-time deployment may be considered as a future extension.

## 8. Proposed Technology Stack

| Component | Technology |
|---|---|
| Cloud platform | Microsoft Azure |
| Data platform | Azure Databricks |
| Storage | Delta Lake |
| Data transformation | dbt |
| Programming | Python, SQL |
| Statistical modeling | Python statistical libraries |
| Machine learning | Scikit-learn, XGBoost |
| Experiment tracking | MLflow |
| Model registry | MLflow / Unity Catalog |
| Automated testing | pytest, dbt tests |
| Version control | Git, GitHub |
| CI/CD | GitHub Actions |
| Orchestration | Databricks Jobs |
| Business intelligence | Power BI |
| Development environment | VS Code |

Final infrastructure choices depend on Azure permissions, available resources, and budget.

## 9. Project Deliverables

| ID | Deliverable |
|---|---|
| D01 | Project Charter |
| D02 | Business and technical requirements |
| D03 | System architecture |
| D04 | Data dictionary and data model |
| D05 | Test strategy and test plan |
| D06 | Risk assessment |
| D07 | Automated data ingestion pipeline |
| D08 | dbt transformation pipeline |
| D09 | Automated data quality framework |
| D10 | Feature engineering pipeline |
| D11 | Statistical and machine learning models |
| D12 | Automated model training pipeline |
| D13 | MLflow experiment tracking and model registry |
| D14 | Automated testing framework |
| D15 | CI/CD pipeline |
| D16 | Deployed batch inference pipeline |
| D17 | Model monitoring and retraining workflow |
| D18 | Power BI dashboard |
| D19 | Test execution and defect reports |
| D20 | Final technical documentation |

## 10. Success Criteria

The project will be considered successful when:

- The end-to-end data pipeline can be executed reproducibly.
- Critical data quality requirements are validated automatically.
- Data transformations are documented and traceable.
- Model training is reproducible.
- Model experiments and versions are tracked in MLflow.
- Predictive performance is evaluated against a baseline model.
- Model calibration and temporal generalization are assessed.
- No known critical data leakage issues remain.
- All critical automated tests pass before deployment.
- Failed quality gates prevent deployment.
- An approved model is deployed in an Azure demonstration environment.
- Batch predictions are generated successfully.
- Data drift and model monitoring workflows are demonstrated.
- A controlled retraining and rollback process is demonstrated.
- Business intelligence dashboards communicate relevant insights.
- Technical and testing documentation is complete.

Quantitative model acceptance thresholds will be established after exploratory analysis and baseline model evaluation.

## 11. Initial Risk Assessment

| Risk ID | Risk | Mitigation |
|---|---|---|
| R01 | Data leakage | Point-in-time feature validation and temporal splitting |
| R02 | Ambiguous variable definitions | Metadata validation and documentation |
| R03 | Class imbalance | Appropriate evaluation metrics and training strategies |
| R04 | Model overfitting | Temporal validation and regularization |
| R05 | Historical data limitations | Simulated arrival of new historical data |
| R06 | Data drift | Automated distribution monitoring |
| R07 | Azure costs | Local development and controlled compute usage |
| R08 | Deployment failure | Integration tests and rollback procedures |
| R09 | Security risks | Secure credential management and access control |
| R10 | Excessive project complexity | Incremental development and prioritized deliverables |
| R11 | Model bias | Subgroup performance and fairness assessment |
| R12 | Unclear renewal timing | Validate outcome definition before training |

## 12. Project Milestones

| Milestone | Description |
|---|---|
| M01 | Project planning and requirements |
| M02 | Architecture and test strategy |
| M03 | Development environment setup |
| M04 | Data ingestion and storage |
| M05 | dbt transformation and data quality |
| M06 | Feature engineering |
| M07 | Statistical modeling and model training |
| M08 | MLflow and model registry |
| M09 | Automated testing and CI/CD |
| M10 | Model deployment |
| M11 | Monitoring and retraining |
| M12 | Business intelligence |
| M13 | Final validation and documentation |

## 13. Assumptions and Constraints

- The project uses publicly available historical insurance data.
- The dataset contains one original source table.
- Dimensional models will be derived from that source table.
- New data arrival will be simulated using historical observations.
- Model deployment will take place in a demonstration environment.
- Model performance may not generalize to current insurance portfolios.
- Azure resource usage must remain within an acceptable budget.
- This is an individual portfolio project, not a commissioned insurance company implementation.


