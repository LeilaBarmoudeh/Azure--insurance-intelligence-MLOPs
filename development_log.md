# Development Log

## 1. Project Information

**Project:** Insurance Customer Intelligence & MLOps Platform

**Author:** Leila Barmoudeh

**Development approach:** Incremental development with continuous validation, documentation, and testing.

**Current status:** Under active development.

## 2. Development Milestones

### Milestone 1 – Project Initiation and Planning

**Status:** Completed

Activities:

- Defined business objectives and project scope.
- Selected customer churn prediction as the business use case.
- Identified a real-world insurance customer retention dataset.
- Defined business and technical requirements.
- Designed the target system architecture.
- Established the testing strategy.

Deliverables:

- Project Charter
- Business Requirements
- Technical Requirements
- System Architecture
- Test Strategy

### Milestone 2 – Azure Environment Setup

**Status:** Initial setup completed

Activities:

- Configured the Azure Databricks development environment.
- Established Unity Catalog storage and governance structures.
- Created the insurance_intelligence catalog.
- Created Bronze, Silver, Gold, ML, and Monitoring schemas.
- Created a managed volume for source data.
- Uploaded the insurance dataset.
- Organized the Databricks workspace into functional development folders.

### Milestone 3 – Bronze Data Ingestion

**Status:** Initial implementation completed and verified

Activities:

- Implemented CSV ingestion using PySpark.
- Preserved source column values in the Bronze layer.
- Validated source structure and required columns.
- Added ingestion metadata.
- Created the Bronze Delta table.
- Implemented a target table existence check.
- Verified persisted data.
- Examined Delta table history.
- Tested sequential ingestion idempotency.

Results:

| Metric | Result |
|---|---:|
| Source records | 122,935 |
| Source columns | 22 |
| Metadata columns | 3 |
| Persisted columns | 25 |
| Delta table version | 0 |
| Ingestion tests passed | 9 |
| Sequential idempotency test | PASS |

Incremental ingestion and concurrent execution remain outside the current verification scope.

### Milestone 4 – Bronze Data Quality Framework

**Status:** In progress

Implemented or initiated:

- Column completeness assessment.
- Missing value detection.
- Exact duplicate detection.
- Composite primary key validation.
- Expected schema definition.
- Data type validation.
- Categorical domain validation.
- Numerical range validation.

Remaining activities:

- Review and verify data quality test results.
- Implement business rule validation.
- Implement longitudinal consistency checks.
- Consolidate data quality results.
- Implement critical data quality gates.
- Persist quality reports.
- Develop automated regression tests.

### Milestone 5 – GitHub Integration and Documentation

**Status:** In progress

Activities:

- Created the GitHub repository.
- Established the repository structure.
- Configured Git integration with VS Code.
- Updated the project README.
- Documented the system architecture.
- Integrated exported Databricks source notebooks.
- Updated the .gitignore configuration.
- Prepared test results documentation.
- Prepared the Requirements Traceability Matrix.
- Prepared the Defect and Issue Log.
- Established the Development Log.

Remaining activity:

- Commit and push the latest documentation updates.

## 3. Technical Decision Log

| Decision ID | Technical Decision | Rationale |
|---|---|---|
| TD-001 | Use Azure Databricks | Unified data processing and machine learning environment |
| TD-002 | Use Medallion Architecture | Separate raw, validated, and business-ready data |
| TD-003 | Use Delta Lake | Support transactional storage, versioning, and reproducibility |
| TD-004 | Use Unity Catalog | Centralized data organization and governance |
| TD-005 | Preserve raw source values in Bronze | Maintain source traceability and avoid premature transformations |
| TD-006 | Use explicit ingestion validation | Detect structural issues before downstream processing |
| TD-007 | Use GitHub for version control | Support traceability and maintainability |
| TD-008 | Adopt incremental development | Enable continuous validation and controlled implementation |
| TD-009 | Use managed storage initially | Reduce infrastructure configuration complexity |

## 4. Planned Technology Integration

| Technology | Intended Purpose | Status |
|---|---|---|
| Azure Databricks | Data processing and analytics | In use |
| PySpark | Ingestion and data validation | In use |
| Delta Lake | Transactional data storage | In use |
| Unity Catalog | Data governance | In use |
| GitHub | Version control | In use |
| VS Code | Local development | In use |
| dbt | SQL transformations and data testing | Planned |
| pytest | Automated Python testing | Planned |
| MLflow | Experiment tracking and model lifecycle management | Planned |
| GitHub Actions | Continuous integration and delivery | Planned |
| Databricks Jobs | Pipeline orchestration | Planned |
| Power BI | Business intelligence and reporting | Planned |

## 5. Upcoming Development Activities

### Short-Term

1. Complete Bronze data quality validation.
2. Implement the data quality reporting framework.
3. Implement critical quality gates.
4. Develop the Bronze-to-Silver transformation pipeline.
5. Establish reusable configuration files.
6. Develop automated unit tests.

### Medium-Term

1. Implement Silver and Gold data models.
2. Integrate dbt transformations and tests.
3. Develop a dimensional data warehouse.
4. Implement customer retention KPIs.
5. Develop point-in-time feature engineering.
6. Train and evaluate predictive models.
7. Integrate MLflow experiment tracking.

### Long-Term

1. Implement model registration and versioning.
2. Deploy batch prediction pipelines.
3. Implement CI/CD workflows.
4. Develop data and model monitoring.
5. Implement drift detection.
6. Develop Power BI dashboards.
7. Conduct end-to-end system testing.

## 6. Current Risks and Limitations

- The historical dataset does not provide a live production data feed.
- Incremental data arrival will initially be simulated.
- Some source variable definitions require further investigation.
- Prediction timing and potential data leakage require careful validation.
- Automated testing and deployment are not yet implemented.
- Cloud resource consumption and associated costs require monitoring.
- Requirements traceability mappings require final reconciliation.

## 7. Revision History

| Version | Date | Description |
|---|---|---|
| 0.1 | 2026-12-26 | Initial development log covering project planning, Azure setup, Bronze ingestion, data quality development, and GitHub integration |