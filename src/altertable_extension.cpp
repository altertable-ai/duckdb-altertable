#include "altertable_extension.hpp"
#include "altertable_optimizer.hpp"
#include "altertable_scanner.hpp"
#include "altertable_storage.hpp"
#include "storage/altertable_connection_pool.hpp"

#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/secret/secret.hpp"

using namespace duckdb;

static constexpr const char *SECRET_OPTIONS[] = {"host",     "port",   "user", "password",    "catalog",
                                                 "database", "dbname", "ssl",  "compute_size"};

static unique_ptr<BaseSecret> CreateAltertableSecret(ClientContext &context, CreateSecretInput &input) {
	auto result = make_uniq<KeyValueSecret>(vector<string>(), "altertable", "config", input.name);
	for (auto &option : input.options) {
		auto name = StringUtil::Lower(option.first);
		if (name == "database" || name == "dbname") {
			name = "catalog";
		}
		result->secret_map[Identifier(name)] = option.second.ToString();
	}
	result->redact_keys = {"password"};
	return std::move(result);
}

static void RegisterSecret(ExtensionLoader &loader) {
	SecretType type;
	type.name = "altertable";
	type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	type.default_provider = "config";
	loader.RegisterSecretType(type);

	CreateSecretFunction create_function = {"altertable", "config", CreateAltertableSecret};
	for (auto &option : SECRET_OPTIONS) {
		create_function.named_parameters[Identifier(option)] = LogicalType::VARCHAR;
	}
	loader.RegisterFunction(create_function);
}

static void SetDebugShowQueries(ClientContext &context, SetScope scope, Value &parameter) {
	AltertableConnection::SetDebugPrintQueries(BooleanValue::Get(parameter));
}

static void LoadInternal(ExtensionLoader &loader) {
	auto scan_function = AltertableFunctions::GetScanFunction();
	loader.RegisterFunction(scan_function);
	// kept for compatibility: both functions push down filters
	scan_function.name = "altertable_scan_pushdown";
	loader.RegisterFunction(scan_function);
	loader.RegisterFunction(AltertableFunctions::GetQueryFunction());
	loader.RegisterFunction(AltertableFunctions::GetQueryByNameFunction());
	loader.RegisterFunction(AltertableFunctions::GetExecuteFunction());
	loader.RegisterFunction(AltertableFunctions::GetExecuteByNameFunction());

	RegisterSecret(loader);

	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	StorageExtension::Register(config, "altertable", make_shared_ptr<AltertableStorageExtension>());
	OptimizerExtension::Register(config, AltertableLimitPushdown::GetExtension());

	config.AddExtensionOption("altertable_debug_show_queries",
	                          "DEBUG SETTING: print all queries sent to Altertable to stdout", LogicalType::BOOLEAN,
	                          Value::BOOLEAN(false), SetDebugShowQueries);
	config.AddExtensionOption("altertable_connection_cache",
	                          "Whether to reuse pooled Arrow Flight SQL connections between DuckDB transactions",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true), AltertableConnectionPool::SetConnectionCache);
}

void AltertableExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string AltertableExtension::Version() const {
#ifdef EXT_VERSION_ALTERTABLE
	return EXT_VERSION_ALTERTABLE;
#else
	return "";
#endif
}

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(altertable, loader) {
	LoadInternal(loader);
}
}
