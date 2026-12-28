//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/altertable_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog.hpp"
#include "storage/altertable_connection_pool.hpp"
#include "storage/altertable_schema_set.hpp"

namespace duckdb {

class AltertableCatalog : public Catalog {
public:
	AltertableCatalog(AttachedDatabase &db, AltertableConnectionConfig config, string attach_path,
	                  string schema_to_load);

public:
	//! Returns nullptr if there is no attached Altertable database with this name
	static optional_ptr<AltertableCatalog> TryGet(ClientContext &context, const Identifier &database);
	static AltertableCatalog &Get(ClientContext &context, const Identifier &database);

	//! The remote catalog to use. If empty, the server selects one.
	const string &GetRemoteCatalog() const {
		return remote_catalog;
	}
	AltertableConnectionPool &GetConnectionPool() {
		return connection_pool;
	}
	bool IsReadOnly() const;
	void ClearCache();
	//! Run a query, so that ATTACH fails on bad credentials, unreachable hosts, or an invalid remote catalog
	void ValidateConnection();

public:
	void Initialize(bool load_builtin) override {
	}
	string GetCatalogType() override {
		return "altertable";
	}
	optional<Identifier> GetDefaultSchema() const override {
		return default_schema;
	}
	bool InMemory() override {
		return false;
	}
	string GetDBPath() override {
		return attach_path;
	}
	DatabaseSize GetDatabaseSize(ClientContext &context) override;
	//! Functions, types, etc. are never looked up in Altertable databases
	CatalogLookupBehavior CatalogTypeLookupRule(CatalogType type) const override;

	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;
	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;
	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;

	//! Queries and statements that only involve this database are sent to the remote server as a whole
	bool Supports(RemoteCapability capability) const override;
	bool SupportsPushdown(const SQLStatement &statement) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, const string &sql) override;

	//! Everything else is planned locally: only inserting local rows is supported
	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;

private:
	void DropSchema(ClientContext &context, DropInfo &info) override;

private:
	const string remote_catalog;
	const string attach_path;
	const Identifier default_schema;
	AltertableConnectionPool connection_pool;
	AltertableSchemaSet schemas;
};

} // namespace duckdb
