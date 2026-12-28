#include "storage/altertable_schema_set.hpp"
#include "storage/altertable_catalog.hpp"
#include "storage/altertable_schema_entry.hpp"
#include "storage/altertable_transaction.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"

namespace duckdb {

AltertableSchemaSet::AltertableSchemaSet(Catalog &catalog, string schema_to_load_p)
    : AltertableCatalogSet(catalog), schema_to_load(std::move(schema_to_load_p)) {
}

vector<shared_ptr<CatalogEntry>> AltertableSchemaSet::LoadEntries(AltertableTransaction &transaction) {
	vector<shared_ptr<CatalogEntry>> result;
	auto &remote_catalog = catalog.Cast<AltertableCatalog>().GetRemoteCatalog();
	for (auto &schema_name : transaction.GetConnection()->GetSchemas(remote_catalog)) {
		if (!schema_to_load.empty() && schema_name != schema_to_load) {
			continue;
		}
		CreateSchemaInfo info;
		info.SetQualifiedName(QualifiedName(Identifier(), Identifier(schema_name), Identifier()));
		info.internal = schema_name == "information_schema" || StringUtil::StartsWith(schema_name, "pg_");
		result.push_back(make_shared_ptr<AltertableSchemaEntry>(catalog, info));
	}
	return result;
}

} // namespace duckdb
