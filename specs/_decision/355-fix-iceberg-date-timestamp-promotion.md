# Decisions: fix-iceberg-date-timestamp-promotion

## ADR: Iceberg `date` promotions are read through the shared relaxation cast

**ID:** read-iceberg-date-promotion-through-the-relaxation-cast
**Plan:** fix-iceberg-date-timestamp-promotion
**Status:** Accepted
**Supersedes:** refuse-iceberg-date-promotion-from-schema-history

### Context

The Iceberg spec requires a reader to infer a manifest bound's original type from its width, and the Iceberg library does so for a `date` bound under a `timestamp` or `timestamp_ns` column.

### Decision

The planner reads a table with a `date` to `timestamp` or `timestamp_ns` promotion like any other promoted table. Schema history decides one thing: a filter prunes no file by a promoted `date` column that an identity or bucket partition field uses, because the old files' partition values are not promoted. The scan casts each old file's dates to the promoted type, and one supported-pair set decides that cast for every table format.

### Consequences

- A direct-storage directory that mixes `date` and `timestamp_ns` files folds into one `timestamp_ns` column, and a date outside the `timestamp_ns` range fails the query instead of the declaration.
