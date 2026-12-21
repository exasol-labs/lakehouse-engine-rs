# Code Review Findings: change-toolchain-rust-1-100

## Summary
- Files reviewed: 11
- Total findings: 1

## Findings

### .github/workflows/ci.yml

#### [STALE_TOOLCHAIN_PIN] "Drop the runner's preinstalled Rust" steps keep only 1.98.1, so they uninstall 1.100.1
- Location: lines 64, 101, 130, 161, 232 (`build-so`, and the jobs that follow at those lines); the same pattern in `.github/actions/e2e-setup/action.yml` line 32
- Issue: Each step runs `rustup toolchain list | awk '{print $1}' | grep -v '1\.98\.1' | xargs -r -n1 rustup toolchain uninstall`. After this change, the toolchain installed by the preceding `dtolnay/rust-toolchain@be52e43…` step is `1.100.1-x86_64-unknown-linux-gnu`. `grep -v '1\.98\.1'` does not filter it out, so the step uninstalls the toolchain the job has just installed. In the lint job (line 130), this runs after `rustup component add rustfmt clippy --toolchain 1.100.1`, so the components are removed too. A rustup auto-install through `rust-toolchain.toml` brings back only the default profile, and the cache key that #133 stabilizes changes. The plan's "No stale pin" grep (`'1\.98\.1\|0\.34\.0'`) misses these lines because the file holds the escaped text `1\.98\.1`, which that BRE does not match. The plan's CI toolchain requirement ("every `--toolchain 1.98.1` ... reads `1.100.1`") calls for every toolchain reference to move.
- Fix: In `.github/workflows/ci.yml` lines 64, 101, 130, 161, 232 and `.github/actions/e2e-setup/action.yml` line 32, replace `grep -v '1\.98\.1'` with `grep -v '1\.100\.1'`. Then confirm with `grep -rnF '98' .github` that no `1.98` or `1\.98` text remains.
