#include "altertable_scanner.hpp"
#include "storage/altertable_catalog.hpp"
#include "storage/altertable_transaction.hpp"

namespace duckdb {

struct AltertableExecuteBindData : public TableFunctionData {
	AltertableExecuteBindData(Identifier database, string statement)
	    : database(std::move(database)), statement(std::move(statement)) {
	}

	Identifier database;
	string statement;
};

struct AltertableExecuteState : public GlobalTableFunctionState {
	bool executed = false;
};

static unique_ptr<FunctionData> ExecuteBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto database = Identifier(input.inputs[0].GetValue<string>());
	if (AltertableCatalog::Get(context, database).IsReadOnly()) {
		throw BinderException("Cannot use altertable_execute on read-only attached database \"%s\" (omit READ_ONLY or "
		                      "use read-write ATTACH)",
		                      database.GetIdentifierName());
	}
	names.emplace_back("success");
	return_types.push_back(LogicalType::BOOLEAN);
	return make_uniq<AltertableExecuteBindData>(std::move(database), input.inputs[1].GetValue<string>());
}

static unique_ptr<FunctionData> ExecuteByNameBind(ClientContext &context, TableFunctionBindInput &input,
                                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = ExecuteBind(context, input, return_types, names);
	names = {"affected_rows"};
	return_types = {LogicalType::BIGINT};
	return result;
}

static unique_ptr<GlobalTableFunctionState> InitExecute(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<AltertableExecuteState>();
}

static void Execute(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<AltertableExecuteState>();
	if (state.executed) {
		return;
	}
	state.executed = true;

	auto &bind_data = input.bind_data->Cast<AltertableExecuteBindData>();
	auto &catalog = AltertableCatalog::Get(context, bind_data.database);
	auto affected_rows = AltertableTransaction::Get(context, catalog).ExecuteUpdate(bind_data.statement);
	// the statement may have changed the remote catalog
	catalog.ClearCache();

	auto returns_count = output.data[0].GetType().id() == LogicalTypeId::BIGINT;
	output.data[0].Append(returns_count ? Value::BIGINT(affected_rows) : Value::BOOLEAN(true));
}

TableFunction AltertableFunctions::GetExecuteFunction() {
	return TableFunction("altertable_execute", {LogicalType::VARCHAR, LogicalType::VARCHAR}, Execute, ExecuteBind,
	                     InitExecute);
}

TableFunction AltertableFunctions::GetExecuteByNameFunction() {
	auto result = GetExecuteFunction();
	result.name = "altertable_execute_by_name";
	result.bind = ExecuteByNameBind;
	return result;
}

} // namespace duckdb
