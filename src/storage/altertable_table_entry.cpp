#include "storage/altertable_table_entry.hpp"
#include "storage/altertable_catalog.hpp"
#include "altertable_scanner.hpp"
#include "altertable_utils.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/table_storage_info.hpp"

namespace duckdb {

AltertableTableEntry::AltertableTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info,
                                           vector<string> remote_names_p)
    : TableCatalogEntry(catalog, schema, info), columns(std::move(info.columns)),
      remote_names(std::move(remote_names_p)) {
}

string AltertableTableEntry::GetRemoteReference() const {
	return AltertableUtils::TableReference(catalog.Cast<AltertableCatalog>().GetRemoteCatalog(), schema.name, name);
}

unique_ptr<BaseStatistics> AltertableTableEntry::GetStatistics(ClientContext &context, column_t column_id) {
	return nullptr;
}

TableFunction AltertableTableEntry::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) {
	auto result = make_uniq<AltertableBindData>();
	result->database = catalog.GetName();
	result->table_entry = this;
	result->table_reference = GetRemoteReference();
	result->names = remote_names;
	result->types = GetTypes();
	bind_data = std::move(result);
	return AltertableFunctions::GetScanFunction();
}

TableStorageInfo AltertableTableEntry::GetStorageInfo(ClientContext &context) {
	return TableStorageInfo();
}

void AltertableTableEntry::BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj,
                                                 LogicalUpdate &update, ClientContext &context) {
	// constraints are enforced by the remote server
}

} // namespace duckdb
