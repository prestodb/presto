/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include "presto_cpp/main/types/TypeParser.h"

#include <string_view>
#include <vector>

#include "presto_cpp/main/common/Configs.h"
#include "velox/functions/prestosql/types/parser/TypeParser.h"

namespace facebook::presto {
namespace {

std::string unescapeQuotedIdentifier(const std::string& name) {
  if (name.find("\"\"") == std::string::npos) {
    return name;
  }
  std::string unescaped;
  unescaped.reserve(name.size());
  for (size_t i = 0; i < name.size(); ++i) {
    unescaped.push_back(name[i]);
    if (name[i] == '"' && i + 1 < name.size() && name[i + 1] == '"') {
      ++i;
    }
  }
  return unescaped;
}

velox::TypePtr unescapeRowFieldNames(const velox::TypePtr& type) {
  if (!type || type->isPrimitiveType()) {
    return type;
  }

  if (std::string_view(type->name()) != type->kindName()) {
    const auto params = type->parameters();
    if (params.empty()) {
      return type;
    }
    bool changed = false;
    std::vector<velox::TypeParameter> newParams;
    newParams.reserve(params.size());
    for (const auto& param : params) {
      if (param.kind == velox::TypeParameterKind::kType) {
        auto newChild = unescapeRowFieldNames(param.type);
        if (newChild != param.type) {
          changed = true;
        }
        newParams.emplace_back(std::move(newChild), param.rowFieldName);
      } else {
        newParams.push_back(param);
      }
    }
    if (!changed) {
      return type;
    }
    auto rebuilt = velox::getType(type->name(), newParams);
    return rebuilt ? rebuilt : type;
  }

  switch (type->kind()) {
    case velox::TypeKind::ROW: {
      const auto& rowType = type->asRow();
      const auto size = rowType.size();
      bool changed = false;
      std::vector<std::string> names;
      std::vector<velox::TypePtr> children;
      names.reserve(size);
      children.reserve(size);
      for (uint32_t i = 0; i < size; ++i) {
        auto unescapedName = unescapeQuotedIdentifier(rowType.nameOf(i));
        if (unescapedName != rowType.nameOf(i)) {
          changed = true;
        }
        auto newChild = unescapeRowFieldNames(rowType.childAt(i));
        if (newChild != rowType.childAt(i)) {
          changed = true;
        }
        names.push_back(std::move(unescapedName));
        children.push_back(std::move(newChild));
      }
      if (!changed) {
        return type;
      }
      return velox::ROW(std::move(names), std::move(children));
    }
    case velox::TypeKind::ARRAY: {
      const auto& child = type->childAt(0);
      auto newChild = unescapeRowFieldNames(child);
      if (newChild == child) {
        return type;
      }
      return velox::ARRAY(std::move(newChild));
    }
    case velox::TypeKind::MAP: {
      const auto& key = type->childAt(0);
      const auto& value = type->childAt(1);
      auto newKey = unescapeRowFieldNames(key);
      auto newValue = unescapeRowFieldNames(value);
      if (newKey == key && newValue == value) {
        return type;
      }
      return velox::MAP(std::move(newKey), std::move(newValue));
    }
    case velox::TypeKind::FUNCTION: {
      const auto size = type->size();
      bool changed = false;
      std::vector<velox::TypePtr> children;
      children.reserve(size);
      for (uint32_t i = 0; i < size; ++i) {
        auto newChild = unescapeRowFieldNames(type->childAt(i));
        if (newChild != type->childAt(i)) {
          changed = true;
        }
        children.push_back(std::move(newChild));
      }
      if (!changed) {
        return type;
      }
      auto returnType = std::move(children.back());
      children.pop_back();
      return velox::FUNCTION(std::move(children), std::move(returnType));
    }
    default:
      return type;
  }
}

} // namespace

velox::TypePtr TypeParser::parse(const std::string& text) const {
  if (SystemConfig::instance()->charNToVarcharImplicitCast()) {
    if (text.starts_with("char(") || text.starts_with("CHAR(")) {
      return velox::VARCHAR();
    }
  }
  if (!SystemConfig::instance()->enumTypesEnabled()) {
    if (text.find("BigintEnum") != std::string::npos ||
        text.find("VarcharEnum") != std::string::npos) {
      VELOX_UNSUPPORTED("Unsupported type: {}", text);
    }
  }
  // Varchar-backed Presto logical types that have no Velox type. Native
  // normally never parses these: PrestoToVeloxExpr unwraps the inline cast(...
  // as <T>) (or, for LIKE, the cast(... as LikePattern)) down to the inner
  // varchar. But when such a value is materialized into a projection column —
  // e.g. a remote (RPC) function result feeding LIKE, regexp, or json_extract,
  // where the optimizer hoists the constant pattern below the RPC node — the
  // column's declared type and references to it reach this parser. Their
  // runtime value is the varchar pattern/path, so resolve them to varchar.
  if (text == "LikePattern" || text == "Re2JRegExp" || text == "JsonPath" ||
      text == "CodePoints") {
    return velox::VARCHAR();
  }
  auto it = cache_.find(text);
  if (it != cache_.end()) {
    return it->second;
  }

  auto result = velox::functions::prestosql::parseType(text);
  if (text.find("\"\"") != std::string::npos) {
    result = unescapeRowFieldNames(result);
  }
  cache_.insert({text, result});
  return result;
}
} // namespace facebook::presto
