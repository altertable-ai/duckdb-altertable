//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/altertable_table_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"

namespace duckdb {

class AltertableTableEntry : public TableCatalogEntry {
public:
	AltertableTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info,
	                     vector<string> remote_names);

public:
	const ColumnList &GetColumns() const override {
		return columns;
	}
	//! The names of the columns on the remote server. Column names that only differ by case are distinct there, whereas
	//! DuckDB renames the duplicates.
	const vector<string> &GetRemoteNames() const {
		return remote_names;
	}
	//! A quoted reference to the table on the remote server
	string GetRemoteReference() const;

	unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;
	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override;
	TableStorageInfo GetStorageInfo(ClientContext &context) override;
	void BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update,
	                           ClientContext &context) override;

private:
	ColumnList columns;
	const vector<string> remote_names;
};

} // namespace duckdb
