#include "storage/altertable_transaction.hpp"
#include "storage/altertable_catalog.hpp"

namespace duckdb {

AltertableTransaction::AltertableTransaction(AltertableCatalog &catalog_p, TransactionManager &manager,
                                             ClientContext &context)
    : Transaction(manager, context), catalog(catalog_p) {
}

AltertableTransaction::~AltertableTransaction() {
	try {
		Finish("ROLLBACK");
	} catch (...) { // NOLINT: the connection was discarded, which also ends the remote transaction
	}
}

AltertableTransaction &AltertableTransaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog).Cast<AltertableTransaction>();
}

void AltertableTransaction::Commit() {
	Finish("COMMIT");
}

void AltertableTransaction::Rollback() {
	Finish("ROLLBACK");
}

void AltertableTransaction::Finish(const string &statement) {
	if (!connection) {
		return;
	}
	auto finished_connection = std::move(connection);
	auto &pool = catalog.GetConnectionPool();
	try {
		finished_connection->ExecuteUpdate(statement);
	} catch (...) {
		pool.Release(std::move(finished_connection), false);
		throw;
	}
	pool.Release(std::move(finished_connection), true);
}

shared_ptr<AltertableConnection> AltertableTransaction::GetConnection() {
	lock_guard<mutex> guard(lock);
	if (!connection) {
		auto &pool = catalog.GetConnectionPool();
		auto new_connection = pool.Acquire();
		try {
			new_connection->ExecuteUpdate(catalog.IsReadOnly() ? "BEGIN TRANSACTION READ ONLY" : "BEGIN TRANSACTION");
		} catch (...) {
			pool.Release(std::move(new_connection), false);
			throw;
		}
		connection = std::move(new_connection);
	}
	return connection;
}

int64_t AltertableTransaction::ExecuteUpdate(const string &query) {
	if (catalog.IsReadOnly()) {
		throw BinderException("Cannot modify read-only Altertable database");
	}
	return GetConnection()->ExecuteUpdate(query);
}

CatalogEntry &AltertableTransaction::ReferenceEntry(const shared_ptr<CatalogEntry> &entry) {
	lock_guard<mutex> guard(lock);
	referenced_entries.emplace(*entry, entry);
	return *entry;
}

} // namespace duckdb
