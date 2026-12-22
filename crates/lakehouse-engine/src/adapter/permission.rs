//! The opt-in permission check, against Lakekeeper (#415) or against a Trino deployment's OPA
//! policy (#750): the catalog kinds it accepts and the gate that authorizes a request's tables.

use crate::adapter::catalog_kind::CatalogKind;
use crate::adapter::virtual_table::VirtualTable;
use crate::connection::{CHECK_FIELD, MAPPING_FIELD, OPA_ROW_FILTERS_FIELD, OPA_URI_FIELD};
use crate::permission::{MappedUser, OPA_TRINO, PermissionSettings, PolicySource};
use exasol_udf_sdk::error::UdfError;
use lakehouse_catalog::{
    CatalogSession, ConnectionCreds, LakekeeperCheck, OpaReadCheck, OpaTable, TableReadDecision,
    lakekeeper_batch_check, lakekeeper_management_url, opa_read_decisions, opa_row_filters,
    trino_name,
};
use vs_expression::{Expr, parse_trino_row_filter};

impl PermissionSettings {
    /// Runs before any catalog request, so a CONNECTION the check cannot work with costs none.
    /// The kind is compared, not matched, so a new kind is refused without an edit here.
    pub(crate) fn require_connection(
        &self,
        kind: CatalogKind,
        catalog_uri: &str,
        creds: &ConnectionCreds,
    ) -> Result<(), UdfError> {
        let Self::Enabled { policy, .. } = self else {
            return Ok(());
        };
        if !matches!(kind, CatalogKind::IcebergRest | CatalogKind::Lakekeeper) {
            return Err(UdfError::User(format!(
                "{CHECK_FIELD} = '{}' requires the Iceberg REST or the LAKEKEEPER catalog kind",
                policy.mode()
            )));
        }
        match policy {
            PolicySource::Lakekeeper => lakekeeper_management_url(catalog_uri).map(drop),
            PolicySource::Opa { .. } if creds.has_catalog_auth() => Ok(()),
            PolicySource::Opa { .. } => Err(UdfError::User(format!(
                "{CHECK_FIELD} = '{OPA_TRINO}' requires a 'token', or a 'client_id' and \
                 'client_secret' pair, because OPA is asked with the catalog's bearer token"
            ))),
        }
    }

    /// Builds a pushdown request's check from the current user, which is read only while the
    /// check is on. A refused user fails the request, so a gated request never runs unchecked.
    pub(crate) fn check_for(
        &self,
        current_user: impl FnOnce() -> Option<String>,
    ) -> Result<PermissionCheck, UdfError> {
        let Self::Enabled { mapping, policy } = self else {
            return Ok(PermissionCheck::Off);
        };
        let MappedUser { user, principal } =
            mapping.map_current_user(policy, "query", current_user())?;
        Ok(PermissionCheck::Enforced(PermissionGate {
            user,
            principal,
            policy: policy.clone(),
        }))
    }
}

/// What one request enforces. Only a pushdown under the check is `Enforced`: createVirtualSchema,
/// refresh, and setProperties list as the CONNECTION's identity and check nothing.
pub(crate) enum PermissionCheck {
    Off,
    Enforced(PermissionGate),
}

/// What one check admitted of a table: Lakekeeper decides the whole table, OPA only the column
/// set it was asked about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Admission {
    WholeTable,
    Columns(Vec<String>),
}

/// A table and the source names of the columns a request reads from it.
pub(crate) struct TableRead<'a> {
    pub(crate) table: &'a VirtualTable,
    pub(crate) columns: Vec<&'a str>,
}

impl TableRead<'_> {
    fn columns(&self) -> Vec<String> {
        self.columns.iter().map(ToString::to_string).collect()
    }
}

/// One request's Exasol user, the id that `user_mapping` maps it to, and who decides for it.
pub(crate) struct PermissionGate {
    user: String,
    principal: String,
    policy: PolicySource,
}

impl PermissionGate {
    /// Admits every table of `tables`, keyed by its source name, or refuses them all. Only OPA is
    /// asked about the columns.
    pub(crate) async fn authorize(
        &self,
        session: &CatalogSession,
        tables: &[TableRead<'_>],
        creds: &ConnectionCreds,
    ) -> Result<Vec<(String, Admission)>, UdfError> {
        let principal = &self.principal;
        let (decisions, explanation) = match &self.policy {
            PolicySource::Lakekeeper => {
                let checks: Vec<_> = tables
                    .iter()
                    .map(|read| LakekeeperCheck::ReadTable(read.table.source.clone()))
                    .collect();
                let decisions = lakekeeper_batch_check(session, principal, &checks, creds)
                    .await?
                    .into_iter()
                    .zip(tables)
                    .map(|(allowed, read)| TableReadDecision {
                        table: read.table.source.name.clone(),
                        allowed,
                    })
                    .collect();
                let explanation = format!(
                    "Lakekeeper denies read_data on each, or the table does not exist. Only a \
                     Lakekeeper grant that names the principal '{principal}' lets this user read \
                     a table"
                );
                (decisions, explanation)
            }
            PolicySource::Opa {
                policy_uri,
                trino_catalog,
                ..
            } => {
                let check = self.opa_check(trino_catalog, creds);
                let trino_catalog = check.trino_catalog;
                let opa_tables: Vec<_> = tables
                    .iter()
                    .map(|read| OpaTable {
                        table: &read.table.source.name,
                        columns: read.columns(),
                    })
                    .collect();
                let decisions =
                    opa_read_decisions(session, policy_uri, &check, &opa_tables, creds).await?;
                let denied = if decisions.catalog_allowed {
                    "SelectFromColumns on each"
                } else {
                    "AccessCatalog, and with it every table,"
                };
                let explanation = format!(
                    "The policy at {OPA_URI_FIELD} '{policy_uri}' denies {denied} in the Trino \
                     catalog '{trino_catalog}'"
                );
                (decisions.tables, explanation)
            }
        };
        self.admissions(tables, &decisions, &explanation)
    }

    /// Whether this check applies row filters: only OPA, and only with a row-filter address.
    pub(crate) fn filters_rows(&self) -> bool {
        matches!(
            self.policy,
            PolicySource::Opa {
                row_filters_uri: Some(_),
                ..
            }
        )
    }

    /// The `AND` of every row filter OPA keeps for `table` and the mapped user, over `table`'s
    /// declared columns, or `None` when no filter applies. Trino checks a filter's columns under
    /// its `identity`, so only the mapped user's own filters apply. A refusal names the construct
    /// at fault, never the filter, which is policy.
    pub(crate) async fn row_filter(
        &self,
        session: &CatalogSession,
        table: &VirtualTable,
        creds: &ConnectionCreds,
    ) -> Result<Option<Expr>, UdfError> {
        let PolicySource::Opa {
            row_filters_uri: Some(row_filters_uri),
            trino_catalog,
            ..
        } = &self.policy
        else {
            return Ok(None);
        };
        let check = self.opa_check(trino_catalog, creds);
        let name = &table.source.name;
        let filters = opa_row_filters(session, row_filters_uri, &check, name, creds)
            .await
            .map_err(|error| {
                UdfError::User(format!(
                    "the OPA row filters for table '{name}' and Exasol user '{}' cannot be read: \
                     {error}",
                    self.user
                ))
            })?;
        let columns = table.filter_columns();
        let parsed = filters
            .into_iter()
            .map(|filter| {
                if filter
                    .identity
                    .is_some_and(|identity| identity != self.principal)
                {
                    return Err(UdfError::User(format!(
                        "the OPA row filter at {OPA_ROW_FILTERS_FIELD} for table '{name}' names \
                         another identity, and the adapter applies a row filter only as the \
                         querying user"
                    )));
                }
                parse_trino_row_filter(&filter.expression, &columns, &self.principal).map_err(
                    |reason| {
                        UdfError::User(format!(
                            "the OPA row filter at {OPA_ROW_FILTERS_FIELD} for table '{name}' and \
                         Exasol user '{}' refuses the query: the filter {reason}",
                            self.user
                        ))
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Expr::conjoin(parsed))
    }

    /// Who asks OPA, under the names the policy knows.
    fn opa_check<'a>(
        &'a self,
        trino_catalog: &'a Option<String>,
        creds: &'a ConnectionCreds,
    ) -> OpaReadCheck<'a> {
        OpaReadCheck {
            trino_catalog: trino_catalog.as_deref().unwrap_or(&creds.warehouse),
            trino_user: &self.principal,
        }
    }

    /// What `decisions` admit of `tables`: Lakekeeper the whole table, OPA the columns it was
    /// asked about. A table without an allowing decision counts as denied, so an answer that
    /// covers fewer tables than the request reads never admits it.
    fn admissions(
        &self,
        tables: &[TableRead<'_>],
        decisions: &[TableReadDecision],
        explanation: &str,
    ) -> Result<Vec<(String, Admission)>, UdfError> {
        let mut denied: Vec<String> = Vec::new();
        for read in tables {
            let name = read.table.source.name.as_str();
            let allowed = decisions
                .iter()
                .any(|decision| decision.table == name && decision.allowed);
            let label = self.denial_label(name, &read.columns);
            if !allowed && !denied.contains(&label) {
                denied.push(label);
            }
        }
        if !denied.is_empty() {
            return Err(UdfError::User(format!(
                "the {} permission check refuses the query: Exasol user '{}', mapped by \
                 '{MAPPING_FIELD}' to the {} '{}', may not read {}. {explanation}",
                self.policy.name(),
                self.user,
                self.policy.identity(),
                self.principal,
                denied.join(", ")
            )));
        }
        Ok(tables
            .iter()
            .map(|read| {
                let admission = match self.policy {
                    PolicySource::Lakekeeper => Admission::WholeTable,
                    PolicySource::Opa { .. } => Admission::Columns(read.columns()),
                };
                (read.table.source.name.clone(), admission)
            })
            .collect())
    }

    /// How a denial names `table`. OPA's names the columns its request asked about, lower-cased
    /// as OPA received them, as Trino's denial names the requested columns.
    fn denial_label(&self, table: &str, columns: &[&str]) -> String {
        match self.policy {
            PolicySource::Lakekeeper => table.to_string(),
            PolicySource::Opa { .. } if columns.is_empty() => format!("{table} (no column)"),
            PolicySource::Opa { .. } => {
                let asked: Vec<String> = columns.iter().map(|c| trino_name(c)).collect();
                format!("{table} (columns {})", asked.join(", "))
            }
        }
    }
}

#[cfg(test)]
#[path = "permission_tests.rs"]
mod tests;
