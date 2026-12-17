# Served at /v1/data/lakehouse/allow. Allows what the Lakekeeper bridge allows and reading a generic
# table that Lakekeeper grants, except the catalog for one user and reading the column `secret` of
# two tables. The bridge ORs its allow rules, so a
# deny needs this wrapper above it.
# The column rule denies reads only: `secret` stays listed in column metadata.
package lakehouse

import data.lakekeeper
import data.trino

default allow := false

allow if {
	allowed_by_lakekeeper
	not accesses_denied_catalog
	not reads_denied_column
}

allowed_by_lakekeeper if trino.allow

allowed_by_lakekeeper if reads_granted_generic_table

# The bridge asks about a `table` only, which Lakekeeper denies for every generic table.
reads_granted_generic_table if {
	input.action.operation == "SelectFromColumns"
	table := input.action.resource.table
	trino.is_canonical_tabular_name(table.tableName)
	catalog := trino.catalog_config_by_name[table.catalogName]
	results := lakekeeper.batch_check_results(catalog.lakekeeper_id, [{
		"operation": {"generic-table": {
			"action": {"action": "read_data"},
			"warehouse-id": lakekeeper.warehouse_id_for_name(catalog.lakekeeper_id, catalog.lakekeeper_warehouse),
			"namespace": trino.namespace_for_schema(table.schemaName),
			"table": table.tableName,
		}},
		"identity": {"user": trino.lakekeeper_user_id},
	}])
	results[0].allowed == true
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
