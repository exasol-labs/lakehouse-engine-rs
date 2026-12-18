# The rule of `docs/security.md`, "Generic tables", at the bridge's extension point: the bridge asks
# about a `table` only, which Lakekeeper denies for every generic table.
package trino

import data.lakekeeper

allow_managed if {
	input.action.operation == "SelectFromColumns"
	table := input.action.resource.table
	is_canonical_tabular_name(table.tableName)
	catalog := catalog_config_by_name[table.catalogName]
	results := lakekeeper.batch_check_results(catalog.lakekeeper_id, [{
		"operation": {"generic-table": {
			"action": {"action": "read_data"},
			"warehouse-id": lakekeeper.warehouse_id_for_name(catalog.lakekeeper_id, catalog.lakekeeper_warehouse),
			"namespace": namespace_for_schema(table.schemaName),
			"table": table.tableName,
		}},
		"identity": {"user": lakekeeper_user_id},
	}])
	results[0].allowed == true
}
