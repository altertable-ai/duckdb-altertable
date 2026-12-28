#include "altertable_optimizer.hpp"
#include "altertable_scanner.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"

namespace duckdb {

//! The number of input rows a LIMIT needs so that its parent gets `parent_limit` rows (or all, if that is not set)
static optional_idx GetInputLimit(const LogicalLimit &op, optional_idx parent_limit) {
	optional_idx limit = parent_limit;
	switch (op.limit_val.Type()) {
	case LimitNodeType::UNSET:
		break;
	case LimitNodeType::CONSTANT_VALUE:
		limit = op.limit_val.GetConstantValue();
		if (parent_limit.IsValid()) {
			limit = MinValue(limit.GetIndex(), parent_limit.GetIndex());
		}
		break;
	default:
		return optional_idx();
	}
	if (!limit.IsValid() || op.offset_val.Type() == LimitNodeType::UNSET) {
		return limit;
	}
	if (op.offset_val.Type() != LimitNodeType::CONSTANT_VALUE) {
		return optional_idx();
	}
	return limit.GetIndex() + op.offset_val.GetConstantValue();
}

static void PushLimit(LogicalOperator &op, optional_idx limit) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_LIMIT:
		limit = GetInputLimit(op.Cast<LogicalLimit>(), limit);
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
		break;
	case LogicalOperatorType::LOGICAL_GET: {
		auto bind_data = dynamic_cast<AltertableBindData *>(op.Cast<LogicalGet>().bind_data.get());
		if (bind_data && limit.IsValid()) {
			bind_data->limit = limit;
		}
		break;
	}
	default:
		limit = optional_idx();
		break;
	}
	for (auto &child : op.children) {
		PushLimit(*child, limit);
	}
}

static void Optimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	PushLimit(*plan, optional_idx());
}

OptimizerExtension AltertableLimitPushdown::GetExtension() {
	OptimizerExtension extension;
	extension.optimize_function = Optimize;
	return extension;
}

} // namespace duckdb
