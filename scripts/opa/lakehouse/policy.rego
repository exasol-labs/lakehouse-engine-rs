# Served at /v1/data/lakehouse/allow. Allows what the Lakekeeper bridge allows, except the catalog
# for one user and reading the column `secret` of two tables, and of `filtered` for one user. The
# bridge ORs its allow rules, so a deny needs this wrapper above it.
# The column rule denies reads only: `secret` stays listed in column metadata.
package lakehouse

import data.trino

default allow := false

allow if {
	trino.allow
	not accesses_denied_catalog
	not reads_denied_column
}

# This user holds table grants, so no other rule refuses them.
accesses_denied_catalog if {
	input.action.operation == "AccessCatalog"
	input.action.resource.catalog.name == "lakehouse_authz"
	input.context.identity.user == "lk.opa_catalog_denied@lakehouse.test"
}

# Lower case, as Trino sends every name: `denied_mixed` is stored as `Denied_Mixed`, and its column
# as `Secret`.
reads_denied_column if {
	input.action.operation == "SelectFromColumns"
	table := input.action.resource.table
	table.catalogName == "lakehouse_authz"
	table.schemaName == "opa"
	table.tableName in {"denied_column", "denied_mixed"}
	"secret" in table.columns
}

# This user's row filter reads `secret`, so every read of `filtered` asks about it.
reads_denied_column if {
	input.action.operation == "SelectFromColumns"
	table := input.action.resource.table
	table.catalogName == "lakehouse_authz"
	table.schemaName == "opa"
	table.tableName == "filtered"
	"secret" in table.columns
	input.context.identity.user == "lk.opa_secret_filtered@lakehouse.test"
}
