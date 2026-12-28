#include "altertable_connection.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/common/string_util.hpp"

#include "arrow/ipc/dictionary.h"
#include "arrow/scalar.h"
#include "arrow/table.h"

namespace duckdb {

static atomic<bool> debug_print_queries {false};

template <class T>
static T Unwrap(arrow::Result<T> result, const string &error_message) {
	if (!result.ok()) {
		throw IOException("%s: %s", error_message, result.status().ToString());
	}
	return std::move(result).ValueOrDie();
}

string AltertableConnection::QueryFingerprint(const string &query) {
	return StringUtil::Format("remote SQL (%llu bytes, fingerprint %llu)", query.size(), std::hash<string> {}(query));
}

void AltertableConnection::SetDebugPrintQueries(bool print) {
	debug_print_queries = print;
}

static void DebugPrintQuery(const string &query) {
	if (debug_print_queries) {
		Printer::Print("Altertable " + AltertableConnection::QueryFingerprint(query) + "\n");
	}
}

AltertableConnection::AltertableConnection(std::unique_ptr<arrow::flight::sql::FlightSqlClient> client_p,
                                           arrow::flight::FlightCallOptions call_options_p)
    : client(std::move(client_p)), call_options(std::move(call_options_p)) {
}

static std::pair<std::string, std::string> Authenticate(arrow::flight::FlightClient &client,
                                                        const AltertableConnectionConfig &config) {
	auto result = client.AuthenticateBasicToken({}, config.user, config.password);
	if (result.ok()) {
		return result.ValueOrDie();
	}
	// Flight connects lazily: this is the first RPC, so it also reports transport failures
	auto message = result.status().ToString();
	auto lower = StringUtil::Lower(message);
	bool rejected = StringUtil::Contains(lower, "unauthenticated") || StringUtil::Contains(lower, "unauthorized") ||
	                StringUtil::Contains(lower, "authentication") || StringUtil::Contains(lower, "authorization");
	if (result.status().IsIOError() && !rejected) {
		throw IOException("Failed to connect to Flight server: " + message);
	}
	throw IOException("Authentication failed: " + message);
}

shared_ptr<AltertableConnection> AltertableConnection::Open(const AltertableConnectionConfig &config) {
	auto location = Unwrap(config.ssl ? arrow::flight::Location::ForGrpcTls(config.host, config.port)
	                                  : arrow::flight::Location::ForGrpcTcp(config.host, config.port),
	                       "Failed to create location");
	auto client = Unwrap(arrow::flight::FlightClient::Connect(location), "Failed to connect to Flight server");

	arrow::flight::FlightCallOptions call_options;
	// DuckDB reads the Arrow buffers in place and requires them to be aligned
	call_options.read_options.ensure_alignment = arrow::ipc::Alignment::kDataTypeSpecificAlignment;
	if (!config.user.empty() && !config.password.empty()) {
		call_options.headers.push_back(Authenticate(*client, config));
	}

	auto connection = make_shared_ptr<AltertableConnection>(
	    std::make_unique<arrow::flight::sql::FlightSqlClient>(std::move(client)), std::move(call_options));
	if (!config.catalog.empty()) {
		connection->SetSessionOption("catalog", config.catalog, "catalog");
	}
	if (!config.compute_size.empty()) {
		connection->SetSessionOption("compute_size", config.compute_size, "compute size");
	}
	return connection;
}

void AltertableConnection::SetSessionOption(const string &name, const string &value, const string &label) {
	auto error_message = StringUtil::Format("Failed to set Altertable session %s \"%s\"", label, value);
	arrow::flight::SetSessionOptionsRequest request;
	request.session_options.emplace(name, value);
	auto result = Unwrap(client->SetSessionOptions(call_options, request), error_message);
	auto option_error = result.errors.find(name);
	if (option_error != result.errors.end()) {
		throw IOException("%s: %s", error_message, arrow::flight::ToString(option_error->second.value));
	}
}

std::unique_ptr<arrow::flight::FlightInfo> AltertableConnection::Execute(const string &query) {
	DebugPrintQuery(query);
	return Unwrap(client->Execute(call_options, query), "Failed to execute query");
}

std::unique_ptr<arrow::flight::FlightStreamReader>
AltertableConnection::OpenStream(const arrow::flight::FlightEndpoint &endpoint) {
	return Unwrap(client->DoGet(call_options, endpoint.ticket), "Failed to get stream");
}

std::shared_ptr<arrow::Schema> AltertableConnection::GetExecuteSchema(const string &query) {
	DebugPrintQuery(query);
	arrow::ipc::DictionaryMemo memo;
	auto result = client->GetExecuteSchema(call_options, query);
	if (!result.ok()) {
		// not every statement can be described up front - the schema also comes with the result
		return Unwrap(Execute(query)->GetSchema(&memo), "Failed to get query schema");
	}
	return Unwrap(result.ValueOrDie()->GetSchema(&memo), "Failed to deserialize query schema");
}

int64_t AltertableConnection::ExecuteUpdate(const string &query) {
	DebugPrintQuery(query);
	return Unwrap(client->ExecuteUpdate(call_options, query), "Failed to execute update");
}

std::shared_ptr<arrow::Table> AltertableConnection::ReadTable(const arrow::flight::FlightInfo &info) {
	std::vector<std::shared_ptr<arrow::Table>> tables;
	for (auto &endpoint : info.endpoints()) {
		tables.push_back(Unwrap(OpenStream(endpoint)->ToTable(), "Failed to read stream"));
	}
	if (tables.empty()) {
		throw IOException("Altertable returned no endpoints to read the result from");
	}
	return Unwrap(arrow::ConcatenateTables(tables), "Failed to concatenate Flight endpoint tables");
}

static string GetString(const arrow::ChunkedArray &column, int64_t row) {
	auto value = Unwrap(column.GetScalar(row), "Failed to read metadata");
	return value->is_valid ? value->ToString() : string();
}

vector<vector<string>> AltertableConnection::Query(const string &query) {
	auto table = ReadTable(*Execute(query));
	vector<vector<string>> rows;
	for (int64_t row = 0; row < table->num_rows(); row++) {
		vector<string> values;
		for (auto &column : table->columns()) {
			values.push_back(GetString(*column, row));
		}
		rows.push_back(std::move(values));
	}
	return rows;
}

vector<string> AltertableConnection::GetSchemas(const string &catalog) {
	auto info = Unwrap(client->GetDbSchemas(call_options, catalog.empty() ? nullptr : &catalog, nullptr),
	                   "Failed to list schemas");
	auto table = ReadTable(*info);
	auto catalogs = table->GetColumnByName("catalog_name");
	auto schemas = table->GetColumnByName("db_schema_name");
	if (!schemas) {
		throw IOException("Failed to list schemas: the result did not include a db_schema_name column");
	}
	vector<string> result;
	for (int64_t row = 0; row < table->num_rows(); row++) {
		// the catalog filter is a hint that servers may ignore
		auto row_catalog = catalogs ? GetString(*catalogs, row) : string();
		if (catalog.empty() || row_catalog.empty() || row_catalog == catalog) {
			result.push_back(GetString(*schemas, row));
		}
	}
	return result;
}

} // namespace duckdb
