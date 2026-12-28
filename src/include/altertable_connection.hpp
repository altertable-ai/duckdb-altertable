//===----------------------------------------------------------------------===//
//                         DuckDB
//
// altertable_connection.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "altertable_connection_config.hpp"
#include "arrow/flight/sql/client.h"

namespace duckdb {

//! An authenticated Flight SQL session. Scans share ownership, so a session outlives the streams reading from it.
class AltertableConnection {
public:
	static shared_ptr<AltertableConnection> Open(const AltertableConnectionConfig &config);

	AltertableConnection(std::unique_ptr<arrow::flight::sql::FlightSqlClient> client,
	                     arrow::flight::FlightCallOptions call_options);

public:
	//! Run a query, returning the endpoints to read the result from
	std::unique_ptr<arrow::flight::FlightInfo> Execute(const string &query);
	std::unique_ptr<arrow::flight::FlightStreamReader> OpenStream(const arrow::flight::FlightEndpoint &endpoint);
	std::shared_ptr<arrow::Schema> GetExecuteSchema(const string &query);
	int64_t ExecuteUpdate(const string &query);

	//! Run a metadata query, returning all values as strings (NULL as the empty string)
	vector<vector<string>> Query(const string &query);
	//! List the schemas of a catalog, or of every catalog if it is empty
	vector<string> GetSchemas(const string &catalog);

	//! A description of a query that is safe to log: it reveals neither the SQL text nor its literals
	static string QueryFingerprint(const string &query);
	static void SetDebugPrintQueries(bool print);

private:
	void SetSessionOption(const string &name, const string &value, const string &label);
	std::shared_ptr<arrow::Table> ReadTable(const arrow::flight::FlightInfo &info);

private:
	std::unique_ptr<arrow::flight::sql::FlightSqlClient> client;
	arrow::flight::FlightCallOptions call_options;
};

} // namespace duckdb
