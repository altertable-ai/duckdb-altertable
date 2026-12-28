//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/altertable_transaction.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "altertable_connection.hpp"

namespace duckdb {
class AltertableCatalog;

class AltertableTransaction : public Transaction {
public:
	AltertableTransaction(AltertableCatalog &catalog, TransactionManager &manager, ClientContext &context);
	~AltertableTransaction() override;

	static AltertableTransaction &Get(ClientContext &context, Catalog &catalog);

	void Commit();
	void Rollback();

	//! The connection running this transaction. The first use starts the remote transaction.
	shared_ptr<AltertableConnection> GetConnection();
	int64_t ExecuteUpdate(const string &query);

	//! Keep a catalog entry alive until the end of the transaction, even if it is evicted from the catalog
	CatalogEntry &ReferenceEntry(const shared_ptr<CatalogEntry> &entry);

private:
	//! End the remote transaction, if one was started, and release its connection
	void Finish(const string &statement);

private:
	AltertableCatalog &catalog;
	mutex lock;
	//! Set while the remote transaction is open
	shared_ptr<AltertableConnection> connection;
	reference_map_t<CatalogEntry, shared_ptr<CatalogEntry>> referenced_entries;
};

} // namespace duckdb
