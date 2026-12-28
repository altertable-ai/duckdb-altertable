#include "altertable_utils.hpp"

#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/parser.hpp"

namespace duckdb {

static LogicalType BindType(const ParsedExpression &expr) {
	auto &type = expr.Cast<TypeExpression>();
	auto &name = type.GetTypeName();
	auto &children = type.GetChildren();
	// JSON is not a built-in type, so it has to be resolved here, wherever it is nested
	if (name == "json") {
		return LogicalType::JSON();
	}
	if (name == "list" && children.size() == 1) {
		return LogicalType::LIST(BindType(*children[0]));
	}
	if (name == "map" && children.size() == 2) {
		return LogicalType::MAP(BindType(*children[0]), BindType(*children[1]));
	}
	if (name == "struct") {
		child_list_t<LogicalType> fields;
		for (auto &child : children) {
			fields.emplace_back(child->GetAlias(), BindType(*child));
		}
		return LogicalType::STRUCT(std::move(fields));
	}
	auto result = UnboundType::TryDefaultBind(expr);
	return result.IsUnbound() ? LogicalType::VARCHAR : result;
}

LogicalType AltertableUtils::ParseType(const string &type_name) {
	try {
		auto columns = Parser::GetBuiltinParser().ParseColumnList("c " + type_name);
		auto &type = columns.GetColumn(LogicalIndex(0)).Type();
		return type.IsUnbound() ? BindType(*UnboundType::GetTypeExpression(type)) : type;
	} catch (const std::exception &) { // NOLINT: any value can be read as text
		return LogicalType::VARCHAR;
	}
}

LogicalType AltertableUtils::ToRemoteType(const LogicalType &type) {
	return TypeVisitor::VisitReplace(type, [](const LogicalType &child) -> LogicalType {
		switch (child.id()) {
		case LogicalTypeId::ARRAY:
		case LogicalTypeId::BIT:
		case LogicalTypeId::ENUM:
		case LogicalTypeId::UNION:
			// not supported by the remote storage
			return LogicalType::VARCHAR;
		default:
			// user-defined type names only exist locally
			return child.HasAlias() && !child.IsJSONType() ? child.WithAlias(string()) : child;
		}
	});
}

string AltertableUtils::TableReference(const string &catalog, const Identifier &schema, const Identifier &table) {
	string result;
	if (!catalog.empty()) {
		result += SQLQuotedIdentifier(catalog) + ".";
	}
	return result + SQLQuotedIdentifier(schema) + "." + SQLQuotedIdentifier(table);
}

} // namespace duckdb
