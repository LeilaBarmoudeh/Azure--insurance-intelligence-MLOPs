# Defect and Issue Log

## 1. Purpose

This document records technical defects, data quality issues, and their resolutions throughout the development of the Insurance Customer Intelligence & MLOps Platform.

The objectives are to:

- Maintain traceability of identified defects.
- Document root causes and corrective actions.
- Prevent recurring issues.
- Support regression testing.
- Improve system reliability and maintainability.

## 2. Defect Lifecycle

Identified → Investigated → Resolved → Retested → Closed

## 3. Severity Classification

| Severity | Description |
|---|---|
| Critical | Prevents system operation or compromises data integrity or security |
| High | Prevents a major component from functioning correctly |
| Medium | Affects functionality but has limited impact or a workaround |
| Low | Minor issue with limited operational impact |

## 4. Defect Summary

| Defect ID | Description | Component | Severity | Status |
|---|---|---|---|---|
| DEF-001 | Incorrect CSV parsing | Bronze ingestion | High | Closed |
| DEF-002 | Unsupported write mode | Bronze ingestion | High | Closed |

## 5. Detailed Defect Records

### DEF-001 – Incorrect CSV Parsing

- **Component:** Bronze ingestion
- **Severity:** High
- **Status:** Closed
- **Error:** AssertionError: Unexpected column count: 1

**Root Cause**

The initial CSV reader configuration did not correctly interpret the source file structure.

**Impact**

The source dataset was interpreted as a single column instead of the expected 22 columns.

**Corrective Action**

Corrected the CSV reader configuration.

**Verification**

- Expected column count: 22
- Actual column count: 22
- Expected row count: 122,935
- Actual row count: 122,935
- Source structure validation: PASS

**Related Test Cases:** TC-ING-001, TC-ING-002, TC-ING-003

**Regression Prevention**

Maintain automated source structure validation before writing data to the Bronze layer.

### DEF-002 – Unsupported Write Mode

- **Component:** Bronze ingestion
- **Severity:** High
- **Status:** Closed

**Root Cause**

The selected errorifexists write mode was not supported in the execution context.

**Impact**

The initial Delta table write operation could not be completed as intended.

**Corrective Action**

Implemented an explicit target table existence check before writing the source data.

**Verification**

| Metric | Before re-execution | After re-execution |
|---|---:|---:|
| Row count | 122,935 | 122,935 |
| Delta table version | 0 | 0 |

Idempotency test: PASS

**Related Test Cases:** TC-ING-005, TC-ING-007, TC-ING-008, TC-ING-009

**Regression Prevention**

Maintain automated sequential ingestion idempotency tests.

Additional testing is required for concurrent execution and incremental ingestion.

## 6. Open Data Quality Issues

### DQ-001 – Ambiguous Definition of NClaims2

- **Component:** Data understanding and data quality
- **Status:** Open
- **Provisional severity:** Medium

**Description**

The available dataset documentation appears to describe both NClaims1 and NClaims2 as motor insurance claim counts.

**Potential Impact**

Incorrect interpretation of insurance claim variables could affect feature engineering, business rule validation, statistical analysis, and model interpretation.

**Investigation Plan**

- Review the original dataset documentation.
- Examine the relationship between NClaims2, Claims2, and Types.
- Validate the intended variable definition.
- Update the data dictionary after confirmation.

**Resolution Criteria**

The variable definition must be supported by sufficient evidence before it is used in downstream business rules or predictive modeling.

## 7. Defect Management Policy

Every new defect should include:

- Unique defect identifier.
- Affected component.
- Severity and status.
- Error description.
- Root cause.
- Business or technical impact.
- Corrective action.
- Verification evidence.
- Related test cases.
- Regression prevention measures.

A defect should only be closed after its corrective action has been verified.

## 8. Current Summary

| Metric | Count |
|---|---:|
| Recorded technical defects | 2 |
| Closed technical defects | 2 |
| Open technical defects | 0 |
| Open data quality issues | 1 |

## 9. Revision History

| Version | Date | Description |
|---|---|---|
| 0.1 | 2026-12-26 | Initial defect and issue log |


### DQ-002 – Inconsistent Policy Count Definition

- **Component:** Business Rule Validation
- **Affected variable:** num_policiesC
- **Affected rule:** BR-DQ-003
- **Severity:** Medium (provisional)
- **Status:** Open – mitigated

**Description**

The original dataset documentation describes the variable as the total number of insurance policies held by a customer. However, the observed data contain only two distinct values.

| Value | Frequency |
|---|---:|
| 0 | 23,290 |
| 1 | 99,645 |
| Total | 122,935 |

**Impact**

The original minimum policy count rule failed for all 122,935 records.

**Root Cause Assessment**

An inconsistency exists between the documented variable definition and the observed encoding. The exact business meaning remains unresolved.

**Corrective Action**

- Deactivate BR-DQ-003 while preserving its definition for traceability.
- Introduce a provisional binary domain validation rule.
- Preserve the original source values.
- Exclude the variable from predictive feature engineering until its meaning is clarified.

**Resolution Criteria**

Confirm the business meaning of the observed values through reliable source documentation or clarification from the dataset authors.

**References**

- https://doi.org/10.17632/vfchtm5y7j.1
- https://doi.org/10.1016/j.dib.2021.107639


