//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/altertable_transaction_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/reference_map.hpp"
#include "duckdb/transaction/transaction_manager.hpp"
#include "storage/altertable_transaction.hpp"

namespace duckdb {
class AltertableCatalog;

class AltertableTransactionManager : public TransactionManager {
public:
	AltertableTransactionManager(AttachedDatabase &db, AltertableCatalog &catalog);

	Transaction &StartTransaction(ClientContext &context) override;
	ErrorData CommitTransaction(ClientContext &context, Transaction &transaction) override;
	void RollbackTransaction(Transaction &transaction) override;

	void Checkpoint(ClientContext &context, bool force = false) override;

private:
	unique_ptr<AltertableTransaction> RemoveTransaction(Transaction &transaction);

private:
	AltertableCatalog &catalog;
	mutex transaction_lock;
	reference_map_t<Transaction, unique_ptr<AltertableTransaction>> transactions;
};

} // namespace duckdb
