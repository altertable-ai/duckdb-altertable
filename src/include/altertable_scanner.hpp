//===----------------------------------------------------------------------===//
//                         DuckDB
//
// altertable_scanner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/table_function.hpp"

namespace duckdb {

//! Reads either a remote table or the result of a remote query
struct AltertableBindData : public TableFunctionData {
	//! The attached database to read from. If empty, `dsn` is used to open a separate connection.
	Identifier database;
	string dsn;

	//! The query to run verbatim. If empty, the table is scanned.
	string query;
	string table_reference;
	optional_ptr<TableCatalogEntry> table_entry;
	//! The maximum number of rows that are needed from the table
	optional_idx limit;

	//! The remote column names, and the types DuckDB expects them to be returned as
	vector<string> names;
	vector<LogicalType> types;

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;
};

struct AltertableFunctions {
	//! altertable_scan(dsn, schema, table), also used to scan attached tables
	static TableFunction GetScanFunction();
	//! altertable_query(database or dsn, query)
	static TableFunction GetQueryFunction();
	//! altertable_query_by_name(database, query), used to run queries that were pushed down as a whole
	static TableFunction GetQueryByNameFunction();
	//! altertable_execute(database, statement)
	static TableFunction GetExecuteFunction();
	//! altertable_execute_by_name(database, statement), used to run statements that were pushed down as a whole
	static TableFunction GetExecuteByNameFunction();
};

} // namespace duckdb
