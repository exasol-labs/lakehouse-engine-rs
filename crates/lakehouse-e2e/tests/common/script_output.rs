//! Reads the adapter's debug log: a listener the Exasol container reaches through
//! `SCRIPT_OUTPUT_ADDRESS`, and an adapter schema whose script sets `%udf_debug_level debug`.
//! Read during `EXPLAIN VIRTUAL` only: the redirect destabilizes joins that run scans.

use std::io::Read;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::e2e_harness::{
    ADAPTER_SCRIPT_NAME, LANG_ALIAS, SO_UDF_OBJECT_PATH, create_schema_and_scripts_in,
};
use super::exasol_ws::ExaConn;
use super::stack::env_or;

/// Collects every line any script VM writes to it.
pub struct ScriptOutput {
    port: u16,
    received: Arc<Mutex<String>>,
    accepted: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

impl ScriptOutput {
    /// Binds every interface, because the container connects through the network's gateway.
    pub fn listen() -> Self {
        let listener = TcpListener::bind("0.0.0.0:0").expect("bind the script output listener");
        let port = listener.local_addr().expect("a bound port").port();
        let received = Arc::new(Mutex::new(String::new()));
        let accepted = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicUsize::new(0));
        let (sink, opened, ended) = (
            Arc::clone(&received),
            Arc::clone(&accepted),
            Arc::clone(&closed),
        );
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                opened.fetch_add(1, Ordering::SeqCst);
                let (sink, ended) = (Arc::clone(&sink), Arc::clone(&ended));
                std::thread::spawn(move || {
                    let mut stream = stream;
                    let mut buffer = [0u8; 4096];
                    while let Ok(read @ 1..) = stream.read(&mut buffer) {
                        sink.lock()
                            .unwrap()
                            .push_str(&String::from_utf8_lossy(&buffer[..read]));
                    }
                    ended.fetch_add(1, Ordering::SeqCst);
                });
            }
        });
        Self {
            port,
            received,
            accepted,
            closed,
        }
    }

    /// The address a session sets as `SCRIPT_OUTPUT_ADDRESS`: the host side of the stack's
    /// Docker network.
    pub fn address(&self) -> String {
        format!("{}.0.1:{}", env_or("LH_SUBNET_PREFIX", "10.84"), self.port)
    }

    /// Points `conn`'s later script calls at this listener.
    pub fn attach(&self, conn: &mut ExaConn) {
        conn.execute(&format!(
            "ALTER SESSION SET SCRIPT_OUTPUT_ADDRESS = '{}'",
            self.address()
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
                self.received.lock().unwrap()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Waits until every accepted connection was read to its end, so an absence check sees all
    /// output of the calls before. Panics after 30 seconds.
    pub fn wait_until_drained(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.closed.load(Ordering::SeqCst) < self.accepted.load(Ordering::SeqCst) {
            assert!(
                Instant::now() < deadline,
                "a script output connection stayed open"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// The received lines holding `marker` so far.
    pub fn lines(&self, marker: &str) -> Vec<String> {
        self.received
            .lock()
            .unwrap()
            .lines()
            .filter(|line| line.contains(marker))
            .map(str::to_string)
            .collect()
    }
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
