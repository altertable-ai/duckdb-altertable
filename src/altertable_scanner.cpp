#include "altertable_scanner.hpp"
#include "altertable_utils.hpp"
#include "storage/altertable_catalog.hpp"
#include "storage/altertable_transaction.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter_set.hpp"

#include "arrow/c/bridge.h"

namespace duckdb {

unique_ptr<FunctionData> AltertableBindData::Copy() const {
	return make_uniq<AltertableBindData>(*this);
}

bool AltertableBindData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<AltertableBindData>();
	return database == other.database && dsn == other.dsn && query == other.query &&
	       table_reference == other.table_reference && limit == other.limit && names == other.names &&
	       types == other.types;
}

static shared_ptr<AltertableConnection> GetConnection(ClientContext &context, const AltertableBindData &bind_data) {
	if (bind_data.database.empty()) {
		return AltertableConnection::Open(AltertableConnectionConfig::Parse(bind_data.dsn));
	}
	auto &catalog = AltertableCatalog::Get(context, bind_data.database);
	return AltertableTransaction::Get(context, catalog).GetConnection();
}

//===--------------------------------------------------------------------===//
// Bind
//===--------------------------------------------------------------------===//
static void CheckArrow(const arrow::Status &status) {
	if (!status.ok()) {
		throw IOException("Failed to read Arrow data: %s", status.ToString());
	}
}

static ArrowTableSchema ImportSchema(ClientContext &context, const arrow::Schema &schema) {
	ArrowSchemaWrapper exported;
	CheckArrow(arrow::ExportSchema(schema, &exported.arrow_schema));
	ArrowTableSchema result;
	ArrowTableFunction::PopulateArrowTableSchema(context, result, exported.arrow_schema);
	return result;
}

static void BindColumns(ClientContext &context, const string &query, AltertableBindData &bind_data,
                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto remote_schema = GetConnection(context, bind_data)->GetExecuteSchema(query);
	auto schema = ImportSchema(context, *remote_schema);
	for (auto &type : schema.GetTypes()) {
		// the server announces the types it cannot describe as NULL: read those values as text
		return_types.push_back(TypeVisitor::VisitReplace(type, [](const LogicalType &child) -> LogicalType {
			return child.id() == LogicalTypeId::SQLNULL ? LogicalType::VARCHAR : child;
		}));
	}
	names = StringsToIdentifiers(schema.GetNames());
	bind_data.types = return_types;
	for (auto &field : remote_schema->fields()) {
		bind_data.names.push_back(field->name());
	}
}

static unique_ptr<FunctionData> ScanBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<AltertableBindData>();
	result->dsn = input.inputs[0].GetValue<string>();
	auto schema = Identifier(input.inputs[1].GetValue<string>());
	auto table = Identifier(input.inputs[2].GetValue<string>());
	result->table_reference =
	    AltertableUtils::TableReference(AltertableConnectionConfig::Parse(result->dsn).catalog, schema, table);
	BindColumns(context, "SELECT * FROM " + result->table_reference + " LIMIT 0", *result, return_types, names);
	return std::move(result);
}

static unique_ptr<FunctionData> QueryBind(ClientContext &context, TableFunctionBindInput &input,
                                          vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<AltertableBindData>();
	auto database = Identifier(input.inputs[0].GetValue<string>());
	if (AltertableCatalog::TryGet(context, database)) {
		result->database = std::move(database);
	} else {
		result->dsn = input.inputs[0].GetValue<string>();
	}
	result->query = input.inputs[1].GetValue<string>();
	BindColumns(context, result->query, *result, return_types, names);
	return std::move(result);
}

static unique_ptr<FunctionData> QueryByNameBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<Identifier> &names) {
	// never interpret the name as a connection string
	AltertableCatalog::Get(context, Identifier(input.inputs[0].GetValue<string>()));
	return QueryBind(context, input, return_types, names);
}

//===--------------------------------------------------------------------===//
// SQL Generation
//===--------------------------------------------------------------------===//
static string ColumnToSQL(const AltertableBindData &bind_data, column_t column_id) {
	if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
		return "rowid";
	}
	if (column_id == COLUMN_IDENTIFIER_EMPTY) {
		// only the number of rows matters
		return "NULL";
	}
	return SQLQuotedIdentifier::ToString(bind_data.names[column_id]);
}

//! DuckDB represents some filters (e.g. bloom filters) by internal functions that only exist locally
static bool ContainsInternalFunction(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    TableFilterFunctions::IsTableFilterFunction(expr.Cast<BoundFunctionExpression>().Function())) {
		return true;
	}
	bool result = false;
	ExpressionIterator::EnumerateChildren(
	    expr, [&](const Expression &child) { result = result || ContainsInternalFunction(child); });
	return result;
}

//! Render a filter on a column. Returns an empty string for filters that can be skipped.
static string FilterToSQL(const Expression &filter, const string &column) {
	if (ExpressionFilter::IsRootOptionalExpression(filter)) {
		// optional filters only reduce the number of rows to read: another operator removes the other rows
		auto child = ExpressionFilter::GetOptionalFilterChild(filter);
		return child && !ContainsInternalFunction(*child) ? FilterToSQL(*child, column) : string();
	}
	if (filter.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		vector<string> conditions;
		for (auto &child : filter.Cast<BoundConjunctionExpression>().GetChildren()) {
			auto condition = FilterToSQL(*child, column);
			if (!condition.empty()) {
				conditions.push_back(std::move(condition));
			}
		}
		return StringUtil::Join(conditions, " AND ");
	}
	if (ContainsInternalFunction(filter)) {
		throw NotImplementedException("Unsupported table filter for Altertable pushdown: %s", filter.ToString());
	}
	auto expr = filter.Copy();
	// references are rendered using their alias
	BoundReferenceExpression column_reference(Identifier(column), LogicalType::INVALID, 0ULL);
	ExpressionFilter::ReplaceExpressionRecursive(expr, column_reference);
	return "(" + expr->ToString() + ")";
}

static string GetScanQuery(const AltertableBindData &bind_data, const TableFunctionInitInput &input) {
	vector<string> columns;
	if (input.projection_ids.empty()) {
		for (auto column_id : input.column_ids) {
			columns.push_back(ColumnToSQL(bind_data, column_id));
		}
	} else {
		// the other columns are only used by filters
		for (auto projection_id : input.projection_ids) {
			columns.push_back(ColumnToSQL(bind_data, input.column_ids[projection_id]));
		}
	}
	auto result = "SELECT " + StringUtil::Join(columns, ", ") + " FROM " + bind_data.table_reference;

	if (input.filters) {
		if (input.filters->HasMultiColumnFilters()) {
			throw NotImplementedException("Unsupported multi-column table filter for Altertable pushdown");
		}
		vector<string> conditions;
		for (auto &entry : *input.filters) {
			auto column_id = input.column_ids[entry.GetIndex().GetIndexUnsafe()];
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "Altertable scan");
			auto condition = FilterToSQL(*filter.expr, ColumnToSQL(bind_data, column_id));
			if (!condition.empty()) {
				conditions.push_back(std::move(condition));
			}
		}
		if (!conditions.empty()) {
			result += " WHERE " + StringUtil::Join(conditions, " AND ");
		}
	}
	if (bind_data.limit.IsValid()) {
		result += " LIMIT " + to_string(bind_data.limit.GetIndex());
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//
//! Reads all endpoints of a query result, one after the other
struct AltertableScanState : public GlobalTableFunctionState {
	AltertableScanState(ClientContext &context, shared_ptr<AltertableConnection> connection_p, const string &query)
	    : connection(std::move(connection_p)), flight_info(connection->Execute(query)),
	      arrow_state(make_uniq<ArrowArrayWrapper>(), context) {
		if (flight_info->endpoints().empty()) {
			throw IOException("No endpoints returned for query");
		}
	}

	//! Read the next rows into `chunk`, using the types of the stream. Returns false at the end of the result.
	bool Next(ClientContext &context);

	shared_ptr<AltertableConnection> connection;
	std::unique_ptr<arrow::flight::FlightInfo> flight_info;
	idx_t next_endpoint = 0;
	std::unique_ptr<arrow::flight::FlightStreamReader> reader;

	ArrowTableSchema schema;
	ArrowScanLocalState arrow_state;
	unique_ptr<DataChunk> chunk;

private:
	bool NextBatch(ClientContext &context);
};

bool AltertableScanState::NextBatch(ClientContext &context) {
	while (true) {
		if (!reader) {
			if (next_endpoint == flight_info->endpoints().size()) {
				return false;
			}
			reader = connection->OpenStream(flight_info->endpoints()[next_endpoint++]);
			auto stream_schema = reader->GetSchema();
			CheckArrow(stream_schema.status());
			schema = ImportSchema(context, **stream_schema);
			arrow_state.array_states.clear();
			chunk = make_uniq<DataChunk>();
			chunk->Initialize(context, schema.GetTypes());
		}
		auto next = reader->Next();
		if (!next.ok()) {
			throw IOException("Failed to read next chunk: " + next.status().ToString());
		}
		if (!next->data) {
			reader.reset();
			continue;
		}
		if (next->data->num_rows() > 0) {
			arrow_state.Reset();
			arrow_state.chunk = make_shared_ptr<ArrowArrayWrapper>();
			CheckArrow(arrow::ExportRecordBatch(*next->data, &arrow_state.chunk->arrow_array));
			return true;
		}
	}
}

bool AltertableScanState::Next(ClientContext &context) {
	if (arrow_state.chunk_offset >= NumericCast<idx_t>(arrow_state.chunk->arrow_array.length) && !NextBatch(context)) {
		return false;
	}
	auto remaining_rows = NumericCast<idx_t>(arrow_state.chunk->arrow_array.length) - arrow_state.chunk_offset;
	chunk->Reset();
	chunk->SetChildCardinality(MinValue<idx_t>(STANDARD_VECTOR_SIZE, remaining_rows));
	ArrowTableFunction::ArrowToDuckDB(arrow_state, schema.GetColumns(), *chunk);
	arrow_state.chunk_offset += chunk->size();
	return true;
}

static unique_ptr<GlobalTableFunctionState> InitScan(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<AltertableBindData>();
	auto query = bind_data.query.empty() ? GetScanQuery(bind_data, input) : bind_data.query;
	return make_uniq<AltertableScanState>(context, GetConnection(context, bind_data), query);
}

static void Scan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<AltertableScanState>();
	if (!state.Next(context)) {
		return;
	}
	auto &chunk = *state.chunk;
	if (chunk.ColumnCount() != output.ColumnCount()) {
		throw IOException("Altertable returned %llu columns, but DuckDB expected %llu", chunk.ColumnCount(),
		                  output.ColumnCount());
	}
	output.SetChildCardinality(chunk.size());
	for (idx_t i = 0; i < output.ColumnCount(); i++) {
		auto &source = chunk.data[i];
		auto &target = output.data[i];
		// the types of the stream can differ from the ones the server announced, or that are in the catalog
		if (source.GetType() == target.GetType()) {
			target.Reference(source);
		} else if (source.GetType().id() == LogicalTypeId::VARCHAR && target.GetType().id() == LogicalTypeId::VARCHAR) {
			// JSON is text, and converting it would require the json extension
			target.Reinterpret(source);
		} else {
			// do not depend on session settings: the server sends times without a time zone in UTC
			VectorOperations::DefaultCast(source, target, chunk.size());
		}
	}
}

//===--------------------------------------------------------------------===//
// Functions
//===--------------------------------------------------------------------===//
static virtual_column_map_t GetVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data) {
	virtual_column_map_t result;
	result.emplace(COLUMN_IDENTIFIER_ROW_ID, TableColumn("rowid", LogicalType::ROW_TYPE));
	result.emplace(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN));
	return result;
}

static optional_ptr<TableCatalogEntry> GetTableEntry(optional_ptr<const FunctionData> bind_data) {
	return bind_data->Cast<AltertableBindData>().table_entry;
}

static InsertionOrderPreservingMap<string> ScanToString(TableFunctionToStringInput &input) {
	auto &bind_data = input.bind_data->Cast<AltertableBindData>();
	InsertionOrderPreservingMap<string> result;
	result["Function"] = "ALTERTABLE_SCAN";
	if (!bind_data.query.empty()) {
		result["Query"] = AltertableConnection::QueryFingerprint(bind_data.query);
	}
	return result;
}

TableFunction AltertableFunctions::GetScanFunction() {
	TableFunction result("altertable_scan", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, Scan,
	                     ScanBind, InitScan);
	result.to_string = ScanToString;
	result.get_table_entry = GetTableEntry;
	result.get_virtual_columns = GetVirtualColumns;
	result.projection_pushdown = true;
	result.filter_pushdown = true;
	result.filter_prune = true;
	return result;
}

TableFunction AltertableFunctions::GetQueryFunction() {
	TableFunction result("altertable_query", {LogicalType::VARCHAR, LogicalType::VARCHAR}, Scan, QueryBind, InitScan);
	result.to_string = ScanToString;
	return result;
}

TableFunction AltertableFunctions::GetQueryByNameFunction() {
	auto result = GetQueryFunction();
	result.name = "altertable_query_by_name";
	result.bind = QueryByNameBind;
	return result;
}

} // namespace duckdb
