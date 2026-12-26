# Requirements Traceability Matrix (RTM)

## 1. Purpose

The Requirements Traceability Matrix establishes traceability between business requirements, technical requirements, implementation components, test cases, and verification results.

Its objectives are to:

- Ensure that technical implementation supports business objectives.
- Identify requirements without implementation or test coverage.
- Monitor verification progress.
- Support quality assurance and regression testing.
- Maintain traceability throughout the development lifecycle.

## 2. Reference Documents

- [Project Charter](project_charter.md)
- [Business Requirements](business_requirements.md)
- [Technical Requirements](technical_requirements.md)
- [System Architecture](system_architecture.md)
- [Test Strategy](test_strategy.md)
- [Test Results](test_results.md)

## 3. Status Definitions

| Status | Description |
|---|---|
| PASS | Test executed successfully and expected result confirmed |
| FAIL | Test executed but acceptance criteria not satisfied |
| PENDING | Implementation exists but verification is incomplete |
| PLANNED | Implementation or testing is not yet completed |
| BLOCKED | Implementation or testing cannot proceed |

## 4. Bronze Ingestion Traceability

| Business Req. | Technical Req. | Requirement | Test Case | Status |
|---|---|---|---|---|
| BR-002 | TR-DE-001 | Source data ingestion | TC-ING-001, TC-ING-002 | PASS |
| BR-002 | TR-DE-003 | Delta table storage | TC-ING-005, TC-ING-006 | PASS |
| BR-002 | TR-DE-005 | Source structure validation | TC-ING-002, TC-ING-003 | PASS |
| BR-008 | TR-DE-007 | Ingestion metadata and execution logging | TC-ING-004 | PENDING |
| BR-002 | TR-DE-008 | Sequential ingestion idempotency | TC-ING-007, TC-ING-008, TC-ING-009 | PASS |
| BR-010 | TR-DE-006 | Incremental data ingestion | To be defined | PLANNED |

Implementation:

`notebooks/01_ingestion/01_bronze_ingestion.py`

Verification evidence:

`docs/test_results.md`

## 5. Bronze Data Quality Traceability

| Business Req. | Technical Req. | Requirement | Test Case | Status |
|---|---|---|---|---|
| BR-002 | TR-DQ-001 | Data profiling | TC-DQ-004 | PENDING |
| BR-002 | TR-DQ-002 | Non-missing primary keys | TC-DQ-002 | PENDING |
| BR-002 | TR-DQ-003 | Composite key uniqueness | TC-DQ-003 | PENDING |
| BR-002 | TR-DQ-004 | Valid retention values | TC-DQ-007 | PENDING |
| BR-002 | TR-DQ-005 | Valid claims values | TC-DQ-008 | PENDING |
| BR-002 | TR-DQ-006 | Valid observation years | TC-DQ-007 | PENDING |
| BR-002 | TR-DQ-007 | Missing values, data types and duplicates | TC-DQ-001, TC-DQ-004, TC-DQ-006 | PENDING |
| BR-009 | TR-DQ-008 | Critical data quality gate | TC-DQ-011 | PLANNED |
| BR-008 | TR-DQ-009 | Data quality traceability | TC-DQ-012 | PLANNED |

Implementation:

`notebooks/02_data_quality/01_bronze_data_quality.py`

## 6. Future Requirements Coverage

| Business Req. | Business Objective | Planned Verification |
|---|---|---|
| BR-001 | Customer churn risk identification | Prediction and classification tests |
| BR-003 | Customer retention trends | KPI and aggregation validation |
| BR-004 | Identification of churn drivers | Statistical and model interpretation tests |
| BR-005 | Reliable predictive models | Performance, calibration and leakage tests |
| BR-006 | Business intelligence dashboards | Dashboard and KPI validation |
| BR-007 | Operational monitoring | Pipeline and monitoring tests |
| BR-008 | End-to-end traceability | Data lineage and audit tests |
| BR-009 | Critical quality controls | Negative testing and quality gate validation |
| BR-010 | Processing new data | Incremental ingestion tests |
| BR-011 | Model explainability | Feature importance and explanation tests |
| BR-012 | Data and model drift detection | Drift simulation tests |
| BR-013 | Responsible and fair modeling | Subgroup performance and fairness evaluation |
| BR-014 | Cloud cost management | Resource usage and cost review |
| BR-015 | Maintainability | Unit testing and CI/CD validation |
| BR-016 | Security and governance | Access control and credential management tests |

All verification activities in this section are currently planned.

## 7. Traceability Maintenance

The RTM must be updated whenever:

- A new requirement is introduced.
- An existing requirement changes.
- A new component is implemented.
- A test case is created or modified.
- A test is executed.
- A defect is identified or resolved.

A successful individual test does not automatically demonstrate full satisfaction of a broader business or technical requirement.

## 8. Current Limitations

- Requirement identifiers and mappings must be reconciled with the current approved requirements documents.
- Idempotency verification currently covers sequential execution against the existing source snapshot.
- Ingestion metadata validation does not yet demonstrate complete operational logging.
- Bronze data quality verification remains incomplete.
- Automated regression testing and CI/CD integration are planned.
- Full requirements coverage has not yet been established.

## 9. Revision History

| Version | Date | Description |
|---|---|---|
| 0.1 | 2026-12-26 | Initial draft covering Bronze ingestion and data quality |