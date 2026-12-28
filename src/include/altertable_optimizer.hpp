//===----------------------------------------------------------------------===//
//                         DuckDB
//
// altertable_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

namespace duckdb {

//! Limits the number of rows read by Altertable scans
struct AltertableLimitPushdown {
	static OptimizerExtension GetExtension();
};

} // namespace duckdb
