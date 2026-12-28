//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/altertable_table_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/altertable_catalog_set.hpp"

namespace duckdb {
class SchemaCatalogEntry;

//! The tables and views of a schema
class AltertableTableSet : public AltertableCatalogSet {
public:
	explicit AltertableTableSet(SchemaCatalogEntry &schema);

protected:
	vector<shared_ptr<CatalogEntry>> LoadEntries(AltertableTransaction &transaction) override;
	shared_ptr<CatalogEntry> LoadEntry(AltertableTransaction &transaction, const string &name) override;

private:
	//! Load a single table, or all of them if the name is empty
	vector<shared_ptr<CatalogEntry>> LoadTables(AltertableTransaction &transaction, const string &table_name);

private:
	SchemaCatalogEntry &schema;
};

} // namespace duckdb
