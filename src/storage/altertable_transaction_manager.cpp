#include "storage/altertable_transaction_manager.hpp"
#include "storage/altertable_catalog.hpp"

namespace duckdb {

AltertableTransactionManager::AltertableTransactionManager(AttachedDatabase &db, AltertableCatalog &catalog_p)
    : TransactionManager(db), catalog(catalog_p) {
}

Transaction &AltertableTransactionManager::StartTransaction(ClientContext &context) {
	auto transaction = make_uniq<AltertableTransaction>(catalog, *this, context);
	auto &result = *transaction;
	lock_guard<mutex> guard(transaction_lock);
	transactions[result] = std::move(transaction);
	return result;
}

unique_ptr<AltertableTransaction> AltertableTransactionManager::RemoveTransaction(Transaction &transaction) {
	lock_guard<mutex> guard(transaction_lock);
	auto entry = transactions.find(transaction);
	auto result = std::move(entry->second);
	transactions.erase(entry);
	return result;
}

ErrorData AltertableTransactionManager::CommitTransaction(ClientContext &context, Transaction &transaction) {
	auto finished_transaction = RemoveTransaction(transaction);
	try {
		finished_transaction->Commit();
	} catch (std::exception &ex) {
		catalog.ClearCache();
		return ErrorData(ex);
	}
	return ErrorData();
}

void AltertableTransactionManager::RollbackTransaction(Transaction &transaction) {
	auto finished_transaction = RemoveTransaction(transaction);
	// the cached entries may describe changes that are being undone
	catalog.ClearCache();
	finished_transaction->Rollback();
}

void AltertableTransactionManager::Checkpoint(ClientContext &context, bool force) {
	// CHECKPOINT concerns local storage: do not forward it, as remote engines may treat it as a privileged operation
}

} // namespace duckdb
