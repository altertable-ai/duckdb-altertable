//===----------------------------------------------------------------------===//
//                         DuckDB
//
// altertable_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"

namespace duckdb {

struct AltertableUtils {
	//! The DuckDB type for a type name reported by the remote information_schema
	static LogicalType ParseType(const string &type_name);
	//! The type of a remote column that can store values of a local type
	static LogicalType ToRemoteType(const LogicalType &type);
	//! A quoted, fully qualified reference to a remote table. The catalog may be empty.
	static string TableReference(const string &catalog, const Identifier &schema, const Identifier &table);
};

} // namespace duckdb
