#include "storage/altertable_table_set.hpp"
#include "storage/altertable_catalog.hpp"
#include "storage/altertable_table_entry.hpp"
#include "storage/altertable_transaction.hpp"
#include "altertable_utils.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parser.hpp"

namespace duckdb {

AltertableTableSet::AltertableTableSet(SchemaCatalogEntry &schema_p)
    : AltertableCatalogSet(schema_p.ParentCatalog()), schema(schema_p) {
}

vector<shared_ptr<CatalogEntry>> AltertableTableSet::LoadEntries(AltertableTransaction &transaction) {
	return LoadTables(transaction, string());
}

shared_ptr<CatalogEntry> AltertableTableSet::LoadEntry(AltertableTransaction &transaction, const string &name) {
	auto tables = LoadTables(transaction, name);
	return tables.empty() ? nullptr : std::move(tables[0]);
}

static void AddColumn(CreateTableInfo &info, const string &name, const string &type, bool not_null,
                      const string &default_value) {
	auto index = LogicalIndex(info.columns.LogicalColumnCount());
	ColumnDefinition column(Identifier(name), AltertableUtils::ParseType(type));
	if (!default_value.empty() && default_value != "NULL") {
		column.SetDefaultValue(std::move(Parser::GetBuiltinParser().ParseExpressionList(default_value)[0]));
	}
	info.columns.AddColumn(std::move(column));
	if (not_null) {
		info.constraints.push_back(make_uniq<NotNullConstraint>(index));
	}
}

vector<shared_ptr<CatalogEntry>> AltertableTableSet::LoadTables(AltertableTransaction &transaction,
                                                                const string &table_name) {
	string condition = " AND t.table_schema = " + SQLString(schema.name.GetIdentifierName());
	auto &remote_catalog = catalog.Cast<AltertableCatalog>().GetRemoteCatalog();
	if (!remote_catalog.empty()) {
		condition += " AND t.table_catalog = " + SQLString(remote_catalog);
	}
	if (!table_name.empty()) {
		condition += " AND t.table_name = " + SQLString(table_name);
	}
	auto columns = transaction.GetConnection()->Query(R"(
SELECT t.table_name, c.column_name, c.data_type, c.is_nullable, c.column_default
FROM information_schema.tables t
JOIN information_schema.columns c USING (table_catalog, table_schema, table_name)
WHERE t.table_type IN ('BASE TABLE', 'VIEW'))" + condition +
	                                                  " ORDER BY t.table_name, t.table_catalog, c.ordinal_position");

	vector<shared_ptr<CatalogEntry>> result;
	for (idx_t row = 0; row < columns.size();) {
		auto name = columns[row][0];
		CreateTableInfo info(schema, Identifier(name));
		info.internal = schema.internal;
		info.columns.SetAllowDuplicates(true);
		vector<string> remote_names;
		for (; row < columns.size() && columns[row][0] == name; row++) {
			auto &column = columns[row];
			AddColumn(info, column[1], column[2], column[3] == "NO", column[4]);
			remote_names.push_back(column[1]);
		}
		result.push_back(make_shared_ptr<AltertableTableEntry>(catalog, schema, info, std::move(remote_names)));
	}
	return result;
}

} // namespace duckdb
