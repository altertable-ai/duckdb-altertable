//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/altertable_schema_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/altertable_catalog_set.hpp"

namespace duckdb {

class AltertableSchemaSet : public AltertableCatalogSet {
public:
	//! If `schema_to_load` is empty, all schemas are loaded
	AltertableSchemaSet(Catalog &catalog, string schema_to_load);

protected:
	vector<shared_ptr<CatalogEntry>> LoadEntries(AltertableTransaction &transaction) override;

private:
	const string schema_to_load;
};

} // namespace duckdb
