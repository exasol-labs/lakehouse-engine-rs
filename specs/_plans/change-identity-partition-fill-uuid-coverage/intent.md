# Intent: change-identity-partition-fill-uuid-coverage

## Interview

- Q: Also fix `run_fixtures.sh`, `create_tpch_deletes.sql`, `make_deletes_remote.py`, which cite the same outdated reason? → A: Fix all three
- Q: Amend ADR fragment 001's "no position-delete writer" rejection? → A: Leave it, a historical record
- Q: If seeding a `uuid` identity partition fails with the pinned iceberg-rust? → A: Stop and report, no workaround
- Q: Where to write the plan? → A: New worktree from `origin/main`

## Directions

- [D1] The `uuid` fixture value differs from the `fixed(16)` value (`0x55` bytes), so a swapped column fails the test.
- [D2] The two "delete this file once #340 lands" drop conditions become "once iceberg-rust can commit delete files", the condition that still blocks moving the fixtures off Spark.
