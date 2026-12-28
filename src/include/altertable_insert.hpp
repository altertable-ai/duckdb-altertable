//===----------------------------------------------------------------------===//
//                         DuckDB
//
// altertable_insert.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

namespace duckdb {
class AltertableTableEntry;

//! Inserts local rows into a remote table, creating the table first for CREATE TABLE AS
class AltertableInsert : public PhysicalOperator {
public:
	AltertableInsert(PhysicalPlan &physical_plan, LogicalOperator &op, AltertableTableEntry &table);
	AltertableInsert(PhysicalPlan &physical_plan, LogicalOperator &op, unique_ptr<BoundCreateTableInfo> create_info);

public:
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	bool IsSink() const override {
		return true;
	}
	bool SinkOrderDependent() const override {
		return true;
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;
	bool IsSource() const override {
		return true;
	}

private:
	Catalog &catalog;
	//! The INSERT statement, up to the values
	string insert_prefix;
	unique_ptr<BoundCreateTableInfo> create_info;
};

} // namespace duckdb
