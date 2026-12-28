//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/altertable_catalog_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {
class AltertableTransaction;

//! A cache of remote catalog entries, loaded on first use
class AltertableCatalogSet {
public:
	explicit AltertableCatalogSet(Catalog &catalog);
	virtual ~AltertableCatalogSet() = default;

	optional_ptr<CatalogEntry> GetEntry(AltertableTransaction &transaction, const string &name);
	void Scan(AltertableTransaction &transaction, const std::function<void(CatalogEntry &)> &callback);
	CatalogEntry &AddEntry(AltertableTransaction &transaction, shared_ptr<CatalogEntry> entry);
	//! Load a single entry from the remote server, bypassing the cache
	optional_ptr<CatalogEntry> ReloadEntry(AltertableTransaction &transaction, const string &name);
	void ClearEntries();

protected:
	virtual vector<shared_ptr<CatalogEntry>> LoadEntries(AltertableTransaction &transaction) = 0;
	//! Load a single entry - sets that do not support this return nullptr
	virtual shared_ptr<CatalogEntry> LoadEntry(AltertableTransaction &transaction, const string &name) {
		return nullptr;
	}

private:
	void EnsureLoaded(AltertableTransaction &transaction);

protected:
	Catalog &catalog;

private:
	//! Serializes loading entries from the remote server
	mutex load_lock;
	//! Protects the members below
	mutex entry_lock;
	bool is_loaded = false;
	unordered_map<string, shared_ptr<CatalogEntry>> entries;
	//! Maps names to their exact spelling: names that only differ by case are distinct on the remote server
	case_insensitive_map_t<string> entry_map;
};

} // namespace duckdb
