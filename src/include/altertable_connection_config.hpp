//===----------------------------------------------------------------------===//
//                         DuckDB
//
// altertable_connection_config.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"

namespace duckdb {

struct AltertableConnectionConfig {
	string host = "flight.altertable.ai";
	int32_t port = 443;
	string user;
	string password;
	string catalog;
	string compute_size;
	bool ssl = true;

	//! Parse a connection string: either `key=value ...` pairs or a single word naming the catalog
	static AltertableConnectionConfig Parse(const string &dsn);

	//! Apply a connection string on top of the current options
	void Apply(const string &dsn);
	//! Set a single option by its (case-insensitive) name
	void Set(const string &key, const string &value);
	//! The non-default options as a connection string, without the password
	string ToRedactedDSN() const;
};

} // namespace duckdb
