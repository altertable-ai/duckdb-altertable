#include "altertable_insert.hpp"
#include "altertable_utils.hpp"
#include "storage/altertable_catalog.hpp"
#include "storage/altertable_table_entry.hpp"
#include "storage/altertable_transaction.hpp"
#include "duckdb/common/sql_identifier.hpp"

namespace duckdb {

struct AltertableInsertState : public GlobalSinkState {
	idx_t insert_count = 0;
};

static string GetInsertPrefix(const string &table_reference, const vector<string> &column_names) {
	auto columns = StringUtil::Join(column_names, column_names.size(), ", ",
	                                [](const string &name) { return SQLQuotedIdentifier::ToString(name); });
	return "INSERT INTO " + table_reference + " (" + columns + ") VALUES ";
}

AltertableInsert::AltertableInsert(PhysicalPlan &physical_plan, LogicalOperator &op, AltertableTableEntry &table)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::INSERT, op.types, op.estimated_cardinality),
      catalog(table.catalog), insert_prefix(GetInsertPrefix(table.GetRemoteReference(), table.GetRemoteNames())) {
}

AltertableInsert::AltertableInsert(PhysicalPlan &physical_plan, LogicalOperator &op,
                                   unique_ptr<BoundCreateTableInfo> create_info_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::INSERT, op.types, op.estimated_cardinality),
      catalog(create_info_p->schema.catalog), create_info(std::move(create_info_p)) {
	auto &info = create_info->Base();
	auto &remote_catalog = catalog.Cast<AltertableCatalog>().GetRemoteCatalog();
	auto table_reference =
	    AltertableUtils::TableReference(remote_catalog, create_info->schema.name, info.GetTableName());
	insert_prefix = GetInsertPrefix(table_reference, info.columns.GetColumnNames());
}

unique_ptr<GlobalSinkState> AltertableInsert::GetGlobalSinkState(ClientContext &context) const {
	if (create_info) {
		create_info->schema.CreateTable(catalog.GetCatalogTransaction(context), *create_info);
	}
	return make_uniq<AltertableInsertState>();
}

SinkResultType AltertableInsert::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	vector<string> rows;
	for (idx_t row = 0; row < chunk.size(); row++) {
		vector<string> values;
		for (idx_t column = 0; column < chunk.ColumnCount(); column++) {
			values.push_back(chunk.GetValue(column, row).ToSQLString());
		}
		rows.push_back("(" + StringUtil::Join(values, ", ") + ")");
	}
	if (!rows.empty()) {
		auto &transaction = AltertableTransaction::Get(context.client, catalog);
		transaction.ExecuteUpdate(insert_prefix + StringUtil::Join(rows, ", "));
		input.global_state.Cast<AltertableInsertState>().insert_count += rows.size();
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SourceResultType AltertableInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                   OperatorSourceInput &input) const {
	auto &state = sink_state->Cast<AltertableInsertState>();
	chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(state.insert_count)));
	return SourceResultType::FINISHED;
}

} // namespace duckdb
