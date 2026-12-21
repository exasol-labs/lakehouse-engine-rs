//! The adapter's pushdown state for the statement its VM serves: per virtual schema, the catalog
//! client, what the statement's permission checks admitted of each table, each table's OPA row
//! filter, and the tables it loaded.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use exasol_udf_sdk::error::UdfError;
use futures::future::try_join_all;
use tokio::runtime::Runtime;
use tokio::sync::OnceCell;

use crate::adapter::permission::{
    Admission, PermissionCheck, PermissionGate, PermissionSettings, TableRead,
};
use crate::adapter::properties::VsProperties;
use crate::adapter::pushdown::{AdapterRequest, LoadedTable, ScanCatalog};
use crate::adapter::virtual_table::VirtualTable;
use crate::adapter::{ResolvedConnectionConfig, construct_catalog_client};
use lakehouse_catalog::TableIdentifier;
use vs_expression::Expr;

#[cfg(test)]
#[path = "statement_state_tests.rs"]
mod tests;

/// Lives as long as the adapter VM. Exasol runs one adapter VM per statement (#583), so no entry
/// outlives its statement.
pub(crate) static STATEMENT_STATES: StatementStates<VirtualSchemaState> = StatementStates::new();

/// States keyed by virtual schema name, because nothing establishes that one VM never serves two
/// virtual schemas of a statement, and each must use its own CONNECTION.
pub(crate) struct StatementStates<T> {
    states: Mutex<BTreeMap<String, Arc<T>>>,
}

impl<T> StatementStates<T> {
    pub(crate) const fn new() -> Self {
        Self {
            states: Mutex::new(BTreeMap::new()),
        }
    }

    /// The state kept under `name`, built on a miss. A failed build keeps nothing. The build runs
    /// outside the lock, because it may wait on the network.
    pub(crate) fn get_or_build<E>(
        &self,
        name: &str,
        build: impl FnOnce() -> Result<T, E>,
    ) -> Result<Arc<T>, E> {
        if let Some(state) = self.locked().get(name) {
            return Ok(Arc::clone(state));
        }
        let built = Arc::new(build()?);
        Ok(Arc::clone(
            self.locked().entry(name.to_string()).or_insert(built),
        ))
    }

    fn locked(&self) -> MutexGuard<'_, BTreeMap<String, Arc<T>>> {
        self.states.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One virtual schema's state for its statement, with the runtime it was built on.
pub(crate) struct VirtualSchemaState {
    catalog: StatementCatalog,
    /// Kept, and dropped last, because the client's connection pools and every loaded Iceberg
    /// table hold handles to the runtime they were built on.
    runtime: Runtime,
}

impl VirtualSchemaState {
    pub(crate) fn new(runtime: Runtime, catalog: StatementCatalog) -> Self {
        Self { catalog, runtime }
    }

    pub(crate) fn permission(&self) -> &PermissionSettings {
        &self.catalog.connection.permission
    }

    /// Runs one request's planning on the runtime that built the state's sessions and tables.
    pub(crate) fn block_on<'s, F: Future>(
        &'s self,
        plan: impl FnOnce(&'s StatementCatalog) -> F,
    ) -> F::Output {
        self.runtime.block_on(plan(&self.catalog))
    }
}

/// A virtual schema's catalog as one statement sees it: the client its CONNECTION built, the
/// tables a permission check of the statement admitted, and each table loaded once for every
/// reference. It holds no runtime; the [`VirtualSchemaState`] that owns it keeps one.
pub(crate) struct StatementCatalog {
    connection: ResolvedConnectionConfig,
    client: Box<dyn ScanCatalog>,
    admitted: Mutex<HashMap<String, Admitted>>,
    row_filters: Mutex<HashMap<String, SharedRowFilter>>,
    loaded: Mutex<HashMap<String, SharedLoad>>,
}

/// What the statement's permission checks admitted of one table, by source name.
#[derive(Debug)]
enum Admitted {
    WholeTable,
    /// Each column set that OPA allowed, as the request read it.
    ColumnSets(HashSet<Vec<String>>),
}

/// Reusing a decision only for the identical set keeps a policy over a combination of columns
/// whole: no union of allowed sets is ever read without OPA judging it.
fn needs_check(admitted: Option<&Admitted>, read: &[&str]) -> bool {
    match admitted {
        None => true,
        Some(Admitted::WholeTable) => false,
        Some(Admitted::ColumnSets(sets)) => !sets
            .iter()
            .any(|set| set.iter().map(String::as_str).eq(read.iter().copied())),
    }
}

fn record_admissions(
    admitted: &mut HashMap<String, Admitted>,
    admissions: Vec<(String, Admission)>,
) {
    for (table, admission) in admissions {
        match admission {
            Admission::WholeTable => {
                admitted.insert(table, Admitted::WholeTable);
            }
            Admission::Columns(columns) => {
                let entry = admitted
                    .entry(table)
                    .or_insert_with(|| Admitted::ColumnSets(HashSet::new()));
                if let Admitted::ColumnSets(sets) = entry {
                    sets.insert(columns);
                }
            }
        }
    }
}

/// One identifier's load, which every reference to the table awaits.
type SharedLoad = Arc<OnceCell<Arc<dyn LoadedTable>>>;

/// One identifier's parsed row filter, asked of OPA once per statement.
type SharedRowFilter = Arc<OnceCell<Option<Expr>>>;

/// The cell of `key` in `cells`, created empty on first use, which every caller for `key` shares.
fn shared_cell<T>(cells: &Mutex<HashMap<String, Arc<OnceCell<T>>>>, key: &str) -> Arc<OnceCell<T>> {
    Arc::clone(
        cells
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key.to_string())
            .or_default(),
    )
}

impl StatementCatalog {
    /// Builds `connection`'s catalog client, which issues no request, with no table admitted or
    /// loaded yet.
    pub(super) fn open(
        connection: ResolvedConnectionConfig,
        props: &VsProperties,
        catalog_prefix: Option<String>,
    ) -> Result<Self, UdfError> {
        let client = construct_catalog_client(&connection, props, catalog_prefix)?;
        Ok(Self {
            connection,
            client,
            admitted: Mutex::default(),
            row_filters: Mutex::default(),
            loaded: Mutex::default(),
        })
    }

    pub(crate) fn connection(&self) -> &ResolvedConnectionConfig {
        &self.connection
    }

    /// Runs right after a request is parsed, before it is planned. Every involved table's identifier
    /// passes its kind's rule before any request, so a malformed one surfaces its own error. An
    /// enforced `check` that filters rows then gives each table its row filter, whose columns join
    /// the table's read columns, and asks once about each table whose read columns no earlier
    /// request of the statement was admitted for. Returns `request` with its row filters.
    pub(crate) async fn admit(
        &self,
        request: AdapterRequest,
        check: &PermissionCheck,
    ) -> Result<AdapterRequest, UdfError> {
        for table in request.involved_tables() {
            self.client.check_identifier(&table.source.name)?;
        }
        let request = match check {
            PermissionCheck::Enforced(gate) if gate.filters_rows() => {
                let tables = request.involved_tables().iter();
                let filters =
                    try_join_all(tables.map(|table| self.row_filter(gate, table))).await?;
                request.with_row_filters(filters)?
            }
            _ => request,
        };
        let mut unchecked: Vec<TableRead> = Vec::new();
        for table in request.involved_tables() {
            let columns = request.read_columns(table);
            if needs_check(self.admitted_tables().get(&table.source.name), &columns) {
                unchecked.push(TableRead { table, columns });
            }
        }
        if let PermissionCheck::Enforced(gate) = check
            && !unchecked.is_empty()
        {
            let session = self.client.check_session().await?;
            let admissions = gate
                .authorize(session, &unchecked, &self.connection.creds)
                .await?;
            record_admissions(&mut self.admitted_tables(), admissions);
        }
        Ok(request)
    }

    /// The first request of the statement that reads `table` asks for its row filter, and every
    /// later one reuses it. A failed request keeps nothing.
    async fn row_filter(
        &self,
        gate: &PermissionGate,
        table: &VirtualTable,
    ) -> Result<Option<Expr>, UdfError> {
        let cell = shared_cell(&self.row_filters, &table.source.name);
        cell.get_or_try_init(|| async {
            let session = self.client.check_session().await?;
            gate.row_filter(session, table, &self.connection.creds)
                .await
        })
        .await
        .cloned()
    }

    fn admitted_tables(&self) -> MutexGuard<'_, HashMap<String, Admitted>> {
        self.admitted.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The first caller for an identifier loads the table, and every concurrent or later caller
    /// shares that load. A failed load keeps nothing, so the next caller loads again.
    ///
    /// Every plan reads its tables through here, so a table that no check admitted is never read.
    pub(crate) async fn loaded_table(
        &self,
        table: &TableIdentifier,
    ) -> Result<Arc<dyn LoadedTable>, UdfError> {
        if !matches!(self.connection.permission, PermissionSettings::Off)
            && !self.admitted_tables().contains_key(&table.name)
        {
            return Err(UdfError::User(format!(
                "pushdown: the permission check did not cover table '{}', so the adapter does \
                 not read it",
                table.name
            )));
        }
        // Keyed by name alone: generic and Iceberg tables share one identifier space.
        let cell = shared_cell(&self.loaded, &table.name);
        let connection = self.connection.connection_storage();
        let loaded = cell
            .get_or_try_init(|| self.client.load_for_scan(table, connection))
            .await
            .map(Arc::clone)?;
        if let Some(reason) = loaded.row_filter_refusal()
            && self.has_row_filter(&table.name)
        {
            return Err(UdfError::User(format!(
                "pushdown: table '{}' has an OPA row filter, which the adapter cannot apply: {reason}",
                table.name
            )));
        }
        Ok(loaded)
    }

    /// Whether `admit` gave `name` a row filter in this statement.
    fn has_row_filter(&self, name: &str) -> bool {
        self.row_filters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .and_then(|cell| cell.get())
            .is_some_and(Option::is_some)
    }
}
