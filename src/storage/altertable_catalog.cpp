#include "storage/altertable_catalog.hpp"
#include "storage/altertable_schema_entry.hpp"
#include "storage/altertable_table_entry.hpp"
#include "storage/altertable_transaction.hpp"
#include "altertable_insert.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/sql_statement.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/storage/database_size.hpp"

namespace duckdb {

AltertableCatalog::AltertableCatalog(AttachedDatabase &db, AltertableConnectionConfig config, string attach_path_p,
                                     string schema_to_load)
    : Catalog(db), remote_catalog(config.catalog), attach_path(std::move(attach_path_p)),
      default_schema(schema_to_load.empty() ? DEFAULT_SCHEMA : schema_to_load), connection_pool(std::move(config)),
      schemas(*this, std::move(schema_to_load)) {
}

optional_ptr<AltertableCatalog> AltertableCatalog::TryGet(ClientContext &context, const Identifier &database) {
	auto attached = DatabaseManager::Get(context).GetDatabase(context, database);
	if (!attached || attached->GetCatalog().GetCatalogType() != "altertable") {
		return nullptr;
	}
	return attached->GetCatalog().Cast<AltertableCatalog>();
}

AltertableCatalog &AltertableCatalog::Get(ClientContext &context, const Identifier &database) {
	auto catalog = TryGet(context, database);
	if (!catalog) {
		if (DatabaseManager::Get(context).GetDatabase(context, database)) {
			throw BinderException("Database \"%s\" is not an Altertable database", database.GetIdentifierName());
		}
		throw BinderException("Database \"%s\" not found", database.GetIdentifierName());
	}
	return *catalog;
}

bool AltertableCatalog::IsReadOnly() const {
	return GetAttached().IsReadOnly();
}

void AltertableCatalog::ClearCache() {
	schemas.ClearEntries();
}

void AltertableCatalog::ValidateConnection() {
	auto connection = connection_pool.Acquire();
	try {
		connection->Query("SELECT 1");
	} catch (...) {
		connection_pool.Release(std::move(connection), false);
		throw;
	}
	connection_pool.Release(std::move(connection), true);
}

DatabaseSize AltertableCatalog::GetDatabaseSize(ClientContext &context) {
	// Flight SQL does not expose the size of a database
	return DatabaseSize();
}

CatalogLookupBehavior AltertableCatalog::CatalogTypeLookupRule(CatalogType type) const {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::TYPE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return CatalogLookupBehavior::STANDARD;
	default:
		return CatalogLookupBehavior::NEVER_LOOKUP;
	}
}

//===--------------------------------------------------------------------===//
// Schemas
//===--------------------------------------------------------------------===//
optional_ptr<CatalogEntry> AltertableCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	auto &altertable_transaction = AltertableTransaction::Get(transaction.GetContext(), *this);
	auto remote_info = info.Copy();
	remote_info->SetQualifiedName(QualifiedName(Identifier(remote_catalog), info.SchemaName(), Identifier()));
	altertable_transaction.ExecuteUpdate(remote_info->ToString());
	schemas.ClearEntries();
	return schemas.GetEntry(altertable_transaction, info.SchemaName().GetIdentifierName());
}

void AltertableCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	auto remote_info = info.Copy();
	auto &schema_name = info.GetQualifiedName().Name();
	remote_info->SetQualifiedName(remote_catalog.empty() ? QualifiedName(schema_name)
	                                                     : QualifiedName({Identifier(remote_catalog)}, schema_name));
	AltertableTransaction::Get(context, *this).ExecuteUpdate(remote_info->ToString());
	schemas.ClearEntries();
}

void AltertableCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	schemas.Scan(AltertableTransaction::Get(context, *this),
	             [&](CatalogEntry &schema) { callback(schema.Cast<SchemaCatalogEntry>()); });
}

optional_ptr<SchemaCatalogEntry> AltertableCatalog::LookupSchema(CatalogTransaction transaction,
                                                                 const EntryLookupInfo &schema_lookup,
                                                                 OnEntryNotFound if_not_found) {
	auto &schema_name = schema_lookup.GetEntryName();
	auto entry = schemas.GetEntry(AltertableTransaction::Get(transaction.GetContext(), *this), schema_name);
	if (entry) {
		return entry->Cast<SchemaCatalogEntry>();
	}
	if (if_not_found != OnEntryNotFound::RETURN_NULL) {
		throw BinderException("Schema with name \"%s\" not found", schema_name);
	}
	return nullptr;
}

//===--------------------------------------------------------------------===//
// Remote Execution
//===--------------------------------------------------------------------===//
bool AltertableCatalog::Supports(RemoteCapability capability) const {
	switch (capability) {
	case RemoteCapability::IS_REMOTE:
	case RemoteCapability::EXECUTE_QUERY_NODE:
	case RemoteCapability::EXECUTE_STATEMENT:
		return true;
	default:
		return false;
	}
}

bool AltertableCatalog::SupportsPushdown(const SQLStatement &statement) {
	return !IsReadOnly() && Catalog::SupportsPushdown(statement);
}

static unique_ptr<TableRef> CallFunction(const char *function_name, const Identifier &database, const string &sql) {
	vector<unique_ptr<ParsedExpression>> arguments;
	arguments.push_back(ConstantExpression::String(database.GetIdentifierName()));
	arguments.push_back(ConstantExpression::String(sql));
	auto result = make_uniq<TableFunctionRef>();
	result->function = make_uniq<FunctionExpression>(Identifier(function_name), std::move(arguments));
	return std::move(result);
}

unique_ptr<TableRef> AltertableCatalog::RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) {
	bool returns_rows;
	switch (node->type) {
	case QueryNodeType::INSERT_QUERY_NODE:
		if (IsReadOnly()) {
			throw BinderException("Cannot insert into read-only Altertable database");
		}
		returns_rows = !node->Cast<InsertQueryNode>().returning_list.empty();
		break;
	case QueryNodeType::UPDATE_QUERY_NODE:
	case QueryNodeType::DELETE_QUERY_NODE:
		if (IsReadOnly()) {
			throw BinderException("Cannot modify read-only Altertable database");
		}
		returns_rows = node->type == QueryNodeType::UPDATE_QUERY_NODE
		                   ? !node->Cast<UpdateQueryNode>().returning_list.empty()
		                   : !node->Cast<DeleteQueryNode>().returning_list.empty();
		break;
	default:
		returns_rows = true;
		break;
	}
	return CallFunction(returns_rows ? "altertable_query_by_name" : "altertable_execute_by_name", GetName(),
	                    node->ToString());
}

unique_ptr<TableRef> AltertableCatalog::RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement) {
	if (IsReadOnly()) {
		throw BinderException("Cannot execute write statement on read-only Altertable database");
	}
	return CallFunction("altertable_execute_by_name", GetName(), statement->ToString());
}

unique_ptr<TableRef> AltertableCatalog::RemoteExecute(ClientContext &context, const string &sql) {
	return CallFunction("altertable_query_by_name", GetName(), sql);
}

//===--------------------------------------------------------------------===//
// Local Planning
//===--------------------------------------------------------------------===//
PhysicalOperator &AltertableCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                       LogicalCreateTable &op, PhysicalOperator &plan) {
	if (IsReadOnly()) {
		throw BinderException("Cannot create table in read-only Altertable database");
	}
	auto &table_name = op.info->Base().GetTableName();
	if (op.info->Base().on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT &&
	    op.schema.GetEntry(GetCatalogTransaction(context), CatalogType::TABLE_ENTRY, table_name)) {
		// the source may read the table, but it would be replaced before its rows are read
		throw BinderException("CREATE OR REPLACE TABLE ... AS cannot replace the existing Altertable table \"%s\" with "
		                      "local data; drop the table first",
		                      table_name.GetIdentifierName());
	}
	auto &insert = planner.Make<AltertableInsert>(op, std::move(op.info));
	insert.children.push_back(plan);
	return insert;
}

PhysicalOperator &AltertableCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalInsert &op, optional_ptr<PhysicalOperator> plan) {
	if (IsReadOnly()) {
		throw BinderException("Cannot insert into read-only Altertable database");
	}
	if (!plan) {
		throw BinderException("INSERT DEFAULT VALUES is not supported for Altertable attached tables yet");
	}
	if (op.return_chunk) {
		throw BinderException("INSERT ... RETURNING is not supported for Altertable attached tables yet");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw BinderException("INSERT ON CONFLICT is not supported for Altertable attached tables yet");
	}
	auto &insert = planner.Make<AltertableInsert>(op, op.table.Cast<AltertableTableEntry>());
	insert.children.push_back(*plan);
	return insert;
}

PhysicalOperator &AltertableCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalDelete &op, PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw BinderException("DELETE ... RETURNING is not supported for Altertable attached tables; "
		                      "use altertable_execute() to forward a remote DELETE statement");
	}
	throw BinderException("DELETE from Altertable attached tables is not supported by DuckDB's row-id write path yet; "
	                      "use altertable_execute() to forward a remote DELETE statement");
}

PhysicalOperator &AltertableCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalUpdate &op, PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw BinderException("UPDATE ... RETURNING is not supported for Altertable attached tables; "
		                      "use altertable_execute() to forward a remote UPDATE statement");
	}
	throw BinderException("UPDATE of Altertable attached tables is not supported by DuckDB's row-id write path yet; "
	                      "use altertable_execute() to forward a remote UPDATE statement");
}

} // namespace duckdb
