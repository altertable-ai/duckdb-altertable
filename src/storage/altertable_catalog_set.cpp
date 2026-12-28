#include "storage/altertable_catalog_set.hpp"
#include "storage/altertable_transaction.hpp"

namespace duckdb {

AltertableCatalogSet::AltertableCatalogSet(Catalog &catalog) : catalog(catalog) {
}

void AltertableCatalogSet::EnsureLoaded(AltertableTransaction &transaction) {
	lock_guard<mutex> load_guard(load_lock);
	{
		lock_guard<mutex> entry_guard(entry_lock);
		if (is_loaded) {
			return;
		}
	}
	for (auto &entry : LoadEntries(transaction)) {
		AddEntry(transaction, std::move(entry));
	}
	lock_guard<mutex> entry_guard(entry_lock);
	is_loaded = true;
}

optional_ptr<CatalogEntry> AltertableCatalogSet::GetEntry(AltertableTransaction &transaction, const string &name) {
	EnsureLoaded(transaction);
	{
		lock_guard<mutex> guard(entry_lock);
		auto entry = entries.find(name);
		if (entry == entries.end()) {
			auto exact_name = entry_map.find(name);
			if (exact_name != entry_map.end()) {
				entry = entries.find(exact_name->second);
			}
		}
		if (entry != entries.end()) {
			return transaction.ReferenceEntry(entry->second);
		}
	}
	// the entry may have been created remotely since the entries were loaded
	return ReloadEntry(transaction, name);
}

optional_ptr<CatalogEntry> AltertableCatalogSet::ReloadEntry(AltertableTransaction &transaction, const string &name) {
	auto entry = LoadEntry(transaction, name);
	if (!entry) {
		return nullptr;
	}
	return AddEntry(transaction, std::move(entry));
}

void AltertableCatalogSet::Scan(AltertableTransaction &transaction,
                                const std::function<void(CatalogEntry &)> &callback) {
	EnsureLoaded(transaction);
	vector<reference<CatalogEntry>> scanned_entries;
	{
		lock_guard<mutex> guard(entry_lock);
		for (auto &entry : entries) {
			scanned_entries.push_back(transaction.ReferenceEntry(entry.second));
		}
	}
	for (auto &entry : scanned_entries) {
		callback(entry.get());
	}
}

CatalogEntry &AltertableCatalogSet::AddEntry(AltertableTransaction &transaction, shared_ptr<CatalogEntry> entry) {
	auto &result = transaction.ReferenceEntry(entry);
	auto &name = result.name.GetIdentifierName();
	lock_guard<mutex> guard(entry_lock);
	entry_map.emplace(name, name);
	entries[name] = std::move(entry);
	return result;
}

void AltertableCatalogSet::ClearEntries() {
	lock_guard<mutex> guard(entry_lock);
	entry_map.clear();
	entries.clear();
	is_loaded = false;
}

} // namespace duckdb
