//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/altertable_connection_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "altertable_connection.hpp"

namespace duckdb {

class AltertableConnectionPool {
public:
	static constexpr const idx_t MAX_CONNECTIONS = 64;

	explicit AltertableConnectionPool(AltertableConnectionConfig config);

public:
	//! Take an idle connection, or open a new one. Every acquired connection must be released.
	shared_ptr<AltertableConnection> Acquire();
	//! Hand back a connection. Connections in an unknown state must not be reused.
	void Release(shared_ptr<AltertableConnection> connection, bool reusable);

	static void SetConnectionCache(ClientContext &context, SetScope scope, Value &parameter);

private:
	const AltertableConnectionConfig config;
	mutex lock;
	idx_t active_connections = 0;
	vector<shared_ptr<AltertableConnection>> idle_connections;
};

} // namespace duckdb
