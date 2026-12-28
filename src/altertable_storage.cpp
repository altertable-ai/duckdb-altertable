#include "altertable_storage.hpp"
#include "storage/altertable_catalog.hpp"
#include "storage/altertable_transaction_manager.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"

namespace duckdb {

static constexpr const char *DEFAULT_SECRET_NAME = "__default_altertable";

static unique_ptr<SecretEntry> FindSecret(ClientContext &context, const string &name) {
	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	// temporary secrets take precedence over persistent ones with the same name
	auto secret = secret_manager.GetSecretByName(transaction, name, "memory");
	return secret ? std::move(secret) : secret_manager.GetSecretByName(transaction, name, "local_file");
}

static void ApplySecret(ClientContext &context, const string &name, AltertableConnectionConfig &config) {
	auto entry = FindSecret(context, name.empty() ? DEFAULT_SECRET_NAME : name);
	if (!entry) {
		if (name.empty()) {
			return;
		}
		throw BinderException("Secret with name \"%s\" not found", name);
	}
	auto secret = dynamic_cast<const KeyValueSecret *>(entry->secret.get());
	if (!secret) {
		throw BinderException("Secret with name \"%s\" is not a key-value secret", name);
	}
	for (auto &option : secret->secret_map) {
		if (!option.second.IsNull()) {
			config.Set(option.first.GetIdentifierName(), option.second.ToString());
		}
	}
}

static unique_ptr<Catalog> AltertableAttach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                                            AttachedDatabase &db, const string &name, AttachInfo &info,
                                            AttachOptions &attach_options) {
	if (!Settings::Get<EnableExternalAccessSetting>(DBConfig::GetConfig(context))) {
		throw PermissionException("Attaching Altertable databases is disabled through configuration");
	}

	string secret_name;
	string schema_to_load;
	for (auto &entry : attach_options.options) {
		auto option = StringUtil::Lower(entry.first);
		if (option == "secret") {
			secret_name = entry.second.ToString();
		} else if (option == "schema") {
			schema_to_load = entry.second.ToString();
		} else {
			throw BinderException("Unrecognized option for Altertable attach: %s", entry.first);
		}
	}

	// the options in the path take precedence over the ones in the secret
	AltertableConnectionConfig config;
	ApplySecret(context, secret_name, config);
	config.Apply(info.path);

	auto display_path = AltertableConnectionConfig::Parse(info.path).ToRedactedDSN();
	auto catalog =
	    make_uniq<AltertableCatalog>(db, std::move(config), std::move(display_path), std::move(schema_to_load));
	catalog->ValidateConnection();
	return std::move(catalog);
}

static unique_ptr<TransactionManager>
AltertableCreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info, AttachedDatabase &db,
                                   Catalog &catalog) {
	return make_uniq<AltertableTransactionManager>(db, catalog.Cast<AltertableCatalog>());
}

AltertableStorageExtension::AltertableStorageExtension() {
	attach = AltertableAttach;
	create_transaction_manager = AltertableCreateTransactionManager;
}

} // namespace duckdb
