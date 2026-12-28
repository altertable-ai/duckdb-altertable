#include "storage/altertable_schema_entry.hpp"
#include "storage/altertable_catalog.hpp"
#include "storage/altertable_transaction.hpp"
#include "altertable_utils.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

namespace duckdb {

AltertableSchemaEntry::AltertableSchemaEntry(Catalog &catalog, CreateSchemaInfo &info)
    : SchemaCatalogEntry(catalog, info), tables(*this) {
}

QualifiedName AltertableSchemaEntry::GetRemoteName(const Identifier &entry_name) const {
	return QualifiedName(Identifier(catalog.Cast<AltertableCatalog>().GetRemoteCatalog()), name, entry_name);
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateRemoteEntry(CatalogTransaction transaction, CreateInfo &info) {
	auto &altertable_transaction = AltertableTransaction::Get(transaction.GetContext(), catalog);
	auto entry_name = info.GetQualifiedName().Name();
	info.SetQualifiedName(GetRemoteName(entry_name));
	altertable_transaction.ExecuteUpdate(info.ToString());
	return tables.ReloadEntry(altertable_transaction, entry_name.GetIdentifierName());
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateTable(CatalogTransaction transaction,
                                                              BoundCreateTableInfo &info) {
	auto remote_info = info.Base().Copy();
	auto &columns = remote_info->Cast<CreateTableInfo>().columns;
	for (idx_t i = 0; i < columns.LogicalColumnCount(); i++) {
		auto &column = columns.GetColumnMutable(LogicalIndex(i));
		column.SetType(AltertableUtils::ToRemoteType(column.GetType()));
	}
	return CreateRemoteEntry(transaction, *remote_info);
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	auto remote_info = info.Copy();
	return CreateRemoteEntry(transaction, *remote_info);
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateFunction(CatalogTransaction transaction,
                                                                 CreateFunctionInfo &info) {
	throw BinderException("Altertable databases do not support creating functions");
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                              TableCatalogEntry &table) {
	throw BinderException("Altertable databases do not support creating indexes locally - use altertable_execute to "
	                      "create indexes on the remote server");
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	throw BinderException("Altertable databases do not support creating types - use altertable_execute to create types "
	                      "on the remote server");
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateSequence(CatalogTransaction transaction,
                                                                 CreateSequenceInfo &info) {
	throw BinderException("Altertable databases do not support creating sequences");
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateTableFunction(CatalogTransaction transaction,
                                                                      CreateTableFunctionInfo &info) {
	throw BinderException("Altertable databases do not support creating table functions");
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateCopyFunction(CatalogTransaction transaction,
                                                                     CreateCopyFunctionInfo &info) {
	throw BinderException("Altertable databases do not support creating copy functions");
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction,
                                                                       CreatePragmaFunctionInfo &info) {
	throw BinderException("Altertable databases do not support creating pragma functions");
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::CreateCollation(CatalogTransaction transaction,
                                                                  CreateCollationInfo &info) {
	throw BinderException("Altertable databases do not support creating collations");
}

void AltertableSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
	auto remote_info = info.Copy();
	remote_info->SetQualifiedName(GetRemoteName(info.GetQualifiedName().Name()));
	AltertableTransaction::Get(transaction.GetContext(), catalog).ExecuteUpdate(remote_info->ToString());
	tables.ClearEntries();
}

void AltertableSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
	auto remote_info = info.Copy();
	remote_info->SetQualifiedName(GetRemoteName(info.GetQualifiedName().Name()));
	AltertableTransaction::Get(context, catalog).ExecuteUpdate(remote_info->ToString());
	tables.ClearEntries();
}

static bool IsTableOrView(CatalogType type) {
	return type == CatalogType::TABLE_ENTRY || type == CatalogType::VIEW_ENTRY;
}

void AltertableSchemaEntry::Scan(ClientContext &context, CatalogType type,
                                 const std::function<void(CatalogEntry &)> &callback) {
	if (IsTableOrView(type)) {
		tables.Scan(AltertableTransaction::Get(context, catalog), callback);
	}
}

void AltertableSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
	throw NotImplementedException("Scan without context not supported");
}

optional_ptr<CatalogEntry> AltertableSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                              const EntryLookupInfo &lookup_info) {
	if (!IsTableOrView(lookup_info.GetCatalogType())) {
		return nullptr;
	}
	auto &altertable_transaction = AltertableTransaction::Get(transaction.GetContext(), catalog);
	return tables.GetEntry(altertable_transaction, lookup_info.GetEntryName());
}

} // namespace duckdb
