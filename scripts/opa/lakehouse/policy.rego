# Served at /v1/data/lakehouse/allow. Allows what the Lakekeeper bridge allows, except reading
# the one denied column. The bridge ORs its allow rules, so the deny needs this wrapper above it.
# The rule denies reads only: `secret` stays listed in column metadata.
package lakehouse

import data.trino

default allow := false

allow if {
	trino.allow
	not reads_denied_column
}

reads_denied_column if {
	input.action.operation == "SelectFromColumns"
	table := input.action.resource.table
	table.catalogName == "lakehouse_authz"
	table.schemaName == "opa"
	table.tableName == "denied_column"
	"secret" in table.columns
}
