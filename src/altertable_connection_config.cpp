#include "altertable_connection_config.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

static void SkipSpaces(const string &input, idx_t &pos) {
	while (pos < input.size() && StringUtil::CharacterIsSpace(input[pos])) {
		pos++;
	}
}

static string ParseValue(const string &dsn, idx_t &pos, const string &key) {
	string value;
	if (pos >= dsn.size() || (dsn[pos] != '\'' && dsn[pos] != '"')) {
		while (pos < dsn.size() && !StringUtil::CharacterIsSpace(dsn[pos])) {
			value += dsn[pos++];
		}
		return value;
	}
	auto quote = dsn[pos++];
	while (pos < dsn.size() && dsn[pos] != quote) {
		if (dsn[pos] == '\\' && pos + 1 < dsn.size()) {
			pos++;
		}
		value += dsn[pos++];
	}
	if (pos >= dsn.size()) {
		throw InvalidInputException("Invalid ALTERTABLE connection string: unterminated value for key '%s'", key);
	}
	pos++;
	if (pos < dsn.size() && !StringUtil::CharacterIsSpace(dsn[pos])) {
		throw InvalidInputException("Invalid ALTERTABLE connection string: unexpected characters after key '%s'", key);
	}
	return value;
}

AltertableConnectionConfig AltertableConnectionConfig::Parse(const string &dsn) {
	AltertableConnectionConfig result;
	result.Apply(dsn);
	return result;
}

void AltertableConnectionConfig::Apply(const string &dsn) {
	if (!StringUtil::Contains(dsn, "=")) {
		auto word = dsn;
		StringUtil::Trim(word);
		for (auto c : word) {
			if (StringUtil::CharacterIsSpace(c)) {
				throw InvalidInputException("Invalid ALTERTABLE catalog shorthand: expected a single word");
			}
		}
		if (!word.empty()) {
			catalog = word;
		}
		return;
	}

	idx_t pos = 0;
	for (SkipSpaces(dsn, pos); pos < dsn.size(); SkipSpaces(dsn, pos)) {
		string key;
		while (pos < dsn.size() && dsn[pos] != '=' && !StringUtil::CharacterIsSpace(dsn[pos])) {
			key += dsn[pos++];
		}
		if (key.empty()) {
			throw InvalidInputException("Invalid ALTERTABLE connection string near position %llu", pos);
		}
		SkipSpaces(dsn, pos);
		if (pos >= dsn.size() || dsn[pos] != '=') {
			throw InvalidInputException("Invalid ALTERTABLE connection string: key '%s' has no value", key);
		}
		pos++;
		SkipSpaces(dsn, pos);
		Set(key, ParseValue(dsn, pos, key));
	}
}

static int32_t ParsePort(const string &value) {
	try {
		size_t parsed_characters;
		auto port = std::stoi(value, &parsed_characters);
		if (parsed_characters == value.size() && port > 0 && port <= 65535) {
			return port;
		}
	} catch (const std::exception &) { // NOLINT: reported below, like any other invalid port
	}
	throw InvalidInputException("Invalid ALTERTABLE port value '%s'", value);
}

static bool ParseSSL(const string &value) {
	auto lower_value = StringUtil::Lower(value);
	if (lower_value == "false" || lower_value == "0" || lower_value == "no") {
		return false;
	}
	if (lower_value == "true" || lower_value == "1" || lower_value == "yes" || lower_value.empty()) {
		return true;
	}
	throw InvalidInputException("Invalid ALTERTABLE ssl value '%s'", value);
}

void AltertableConnectionConfig::Set(const string &key, const string &value) {
	auto option = StringUtil::Lower(key);
	if (option == "host") {
		host = value;
	} else if (option == "port") {
		port = ParsePort(value);
	} else if (option == "user") {
		user = value;
	} else if (option == "password") {
		password = value;
	} else if (option == "catalog" || option == "database" || option == "dbname") {
		catalog = value;
	} else if (option == "compute_size") {
		compute_size = value;
	} else if (option == "ssl") {
		ssl = ParseSSL(value);
	} else {
		throw InvalidInputException("Unknown ALTERTABLE connection string key '%s'", option);
	}
}

static string QuoteValue(const string &value) {
	bool needs_quotes = value.empty();
	string escaped;
	for (auto c : value) {
		if (c == '\'' || c == '\\') {
			escaped += '\\';
		}
		escaped += c;
		needs_quotes |= StringUtil::CharacterIsSpace(c) || c == '\'' || c == '"' || c == '\\' || c == '=';
	}
	return needs_quotes ? "'" + escaped + "'" : value;
}

string AltertableConnectionConfig::ToRedactedDSN() const {
	const AltertableConnectionConfig defaults;
	vector<string> options;
	if (host != defaults.host) {
		options.push_back("host=" + QuoteValue(host));
	}
	if (port != defaults.port) {
		options.push_back("port=" + to_string(port));
	}
	if (!user.empty()) {
		options.push_back("user=" + QuoteValue(user));
	}
	if (!password.empty()) {
		options.push_back("password=****");
	}
	if (!catalog.empty()) {
		options.push_back("catalog=" + QuoteValue(catalog));
	}
	if (!compute_size.empty()) {
		options.push_back("compute_size=" + QuoteValue(compute_size));
	}
	if (!ssl) {
		options.push_back("ssl=false");
	}
	return StringUtil::Join(options, " ");
}

} // namespace duckdb
