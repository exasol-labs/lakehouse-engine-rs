# Served at /v1/data/lakehouse/rowFilters: Trino's row filters for `lakehouse_authz.opa.filtered`,
# per Trino user, and for the file table `opa_files`, and none for every other table. The probe
# user's filters are the data document `lakehouse_e2e/probe_filters`, which each test PUTs before
# it queries.
package lakehouse

default rowFilters := []

filtered_table if {
	input.action.operation == "GetRowFilters"
	table := input.action.resource.table
	table.catalogName == "lakehouse_authz"
	table.schemaName == "opa"
	table.tableName == "filtered"
}

static_row_filters := {
	"lk.opa_row_reader@lakehouse.test": [{"expression": "region = 'EU'"}],
	"lk.opa_secret_filtered@lakehouse.test": [{"expression": "secret = 's-1'"}],
}

rowFilters := static_row_filters[input.context.identity.user] if filtered_table

rowFilters := data.lakehouse_e2e.probe_filters if {
	filtered_table
	input.context.identity.user == "lk.opa_probe@lakehouse.test"
}

# The file table of the generic-table OPA test shows every user only its file `public/a.pdf`.
rowFilters := [{"expression": "file_path = 'public/a.pdf'"}] if {
	input.action.operation == "GetRowFilters"
	input.action.resource.table.tableName == "opa_files"
}

# A `result` that is neither an array nor null, which the adapter cannot read.
rowFiltersUnreadable := "region = 'EU'"
