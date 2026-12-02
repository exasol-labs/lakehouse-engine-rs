# Code Review Findings: change-iceberg-unknown-column-read

## Summary
- Files reviewed: 5
- Total findings: 1

## Findings

### crates/lakehouse-engine/src/adapter/pushdown/format/iceberg_tests.rs

#### [MISSING_SCENARIO_TAG] Unit test implementing a spec scenario lacks its Scenario line
- Location: line 1531, `iceberg_v3_types_without_an_exasol_rendering_are_refused_at_declaration`
- Issue: The plan's Scenario Coverage maps "A nested unknown member is refused by name" to this test, and AGENTS.md requires one `/// Scenario: <title>` line per implemented scenario. The test has no doc line, so the scenario is not traceable to its test.
- Fix: Insert `/// Scenario: A nested unknown member is refused by name` directly above the `#[test]` attribute of `iceberg_v3_types_without_an_exasol_rendering_are_refused_at_declaration`.
