#include "storage/altertable_connection_pool.hpp"

namespace duckdb {

static atomic<bool> use_connection_cache {true};

AltertableConnectionPool::AltertableConnectionPool(AltertableConnectionConfig config_p) : config(std::move(config_p)) {
}

void AltertableConnectionPool::SetConnectionCache(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull()) {
		throw BinderException("Cannot be set to NULL");
	}
	use_connection_cache = BooleanValue::Get(parameter);
}

shared_ptr<AltertableConnection> AltertableConnectionPool::Acquire() {
	{
		lock_guard<mutex> guard(lock);
		if (active_connections >= MAX_CONNECTIONS) {
			throw IOException("Failed to get connection from AltertableConnectionPool - maximum connection count "
			                  "exceeded (%llu/%llu max)",
			                  active_connections, MAX_CONNECTIONS);
		}
		active_connections++;
		if (!idle_connections.empty()) {
			auto connection = std::move(idle_connections.back());
			idle_connections.pop_back();
			return connection;
		}
	}
	try {
		return AltertableConnection::Open(config);
	} catch (...) {
		Release(nullptr, false);
		throw;
	}
}

void AltertableConnectionPool::Release(shared_ptr<AltertableConnection> connection, bool reusable) {
	lock_guard<mutex> guard(lock);
	active_connections--;
	if (reusable && use_connection_cache) {
		idle_connections.push_back(std::move(connection));
	}
}

} // namespace duckdb
