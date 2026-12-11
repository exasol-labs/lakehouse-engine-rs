//! Reads the adapter's debug log: the stack's `script-output` service, which the session names in
//! `SCRIPT_OUTPUT_ADDRESS`, and an adapter schema whose script sets `%udf_debug_level debug`.
//! The service stays on the stack's Docker network, so Exasol reaches it the same way on every
//! host. Every script VM opens its own connection, which socat serves in a forked child.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use super::e2e_harness::{
    ADAPTER_SCRIPT_NAME, LANG_ALIAS, SO_UDF_OBJECT_PATH, create_schema_and_scripts_in,
};
use super::exasol_ws::ExaConn;
use super::stack::{env_or, service_logs};

const SERVICE: &str = "script-output";

/// What the `script-output` service received after this value was made.
pub struct ScriptOutput {
    start: usize,
}

impl ScriptOutput {
    /// Marks the end of the service's log, so this value sees only later script calls.
    pub fn since_now() -> Self {
        Self {
            start: service_log().len(),
        }
    }

    /// Points `conn`'s later script calls at the service.
    pub fn attach(&self, conn: &mut ExaConn) {
        conn.execute(&format!(
            "ALTER SESSION SET SCRIPT_OUTPUT_ADDRESS = '{}.0.13:7000'",
            env_or("LH_SUBNET_PREFIX", "10.84")
        ));
    }

    /// Every received line holding `marker`, once `count` of them arrived. Panics after 30
    /// seconds, so a missing line fails the test rather than hanging it.
    pub fn wait_for_lines(&self, marker: &str, count: usize) -> Vec<String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let lines = self.lines(marker);
            if lines.len() >= count {
                return lines;
            }
            assert!(
                Instant::now() < deadline,
                "expected {count} '{marker}' lines in the script output, got: {:?}",
                self.received()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Waits until every connection accepted since [`Self::since_now`] was read to its end, so
    /// an absence check sees all output of the calls before. Panics after 30 seconds.
    pub fn wait_until_drained(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let received = self.received();
            // A child logs its exit after its data on the same stream, so its output is all in.
            let forked: HashSet<&str> = received
                .lines()
                .filter_map(|line| line.split_once("forked off child process "))
                .map(|(_, pid)| pid.trim())
                .collect();
            let exited: HashSet<&str> = received
                .lines()
                .filter(|line| line.contains("] N exiting with status"))
                .filter_map(|line| line.split_once("socat[")?.1.split_once(']'))
                .map(|(pid, _)| pid)
                .collect();
            if forked.is_subset(&exited) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "a script output connection stayed open"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// The received lines holding `marker` so far.
    pub fn lines(&self, marker: &str) -> Vec<String> {
        self.received()
            .lines()
            .filter(|line| line.contains(marker))
            .map(str::to_string)
            .collect()
    }

    fn received(&self) -> String {
        let log = service_log();
        let grown = log
            .get(self.start..)
            .expect("the script-output log must only grow while a test runs");
        String::from_utf8_lossy(grown).into_owned()
    }
}

/// socat writes the received data and its own connection log to stderr, in order.
fn service_log() -> Vec<u8> {
    service_logs(SERVICE, &[]).1
}

/// `schema` with every script of [`create_schema_and_scripts_in`] and an adapter script at
/// `%udf_debug_level debug`.
pub fn create_debug_adapter_schema(conn: &mut ExaConn, schema: &str) {
    create_schema_and_scripts_in(conn, schema);
    conn.execute(&format!(
        r#"CREATE OR REPLACE {LANG_ALIAS} ADAPTER SCRIPT {schema}.{ADAPTER_SCRIPT_NAME} AS
%udf_object {SO_UDF_OBJECT_PATH}
%udf_debug_level debug
/"#
    ));
}
