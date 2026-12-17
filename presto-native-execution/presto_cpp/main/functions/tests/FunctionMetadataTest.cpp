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
#include <gtest/gtest.h>

#include <string_view>

#include "presto_cpp/main/common/tests/test_json.h"
#include "presto_cpp/main/functions/FunctionMetadata.h"
#include "presto_cpp/main/functions/ScalarFunctionRegistration.h"
#include "presto_cpp/main/tvf/spi/ScalarArgument.h"
#include "presto_cpp/main/tvf/spi/TableFunction.h"
#include "presto_cpp/main/types/VeloxToPrestoExpr.h"
#include "presto_cpp/main/types/tests/TestUtils.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/Expressions.h"
#include "velox/expression/VectorFunction.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/Macros.h"
#include "velox/functions/Registerer.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/functions/prestosql/window/WindowFunctionsRegistration.h"
#include "velox/serializers/PrestoSerializer.h"

using namespace facebook::velox;
using namespace facebook::presto;

using json = nlohmann::json;

static const std::string kPrestoDefaultPrefix = "presto.default.";
static constexpr std::string_view kSessionTimestampPrefix = "session.default.";

namespace {

// Simple function half of test_mixed_null_behavior. Uses the default null
// behavior.
template <typename TExec>
struct MixedNullBehaviorSimpleFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  void call(int64_t& result, const int64_t& input) {
    result = input;
  }
};

// Vector function half of test_mixed_null_behavior. Registered with
// defaultNullBehavior(false). Publishing a function never evaluates it.
class MixedNullBehaviorVectorFunction : public exec::VectorFunction {
 public:
  void apply(
      const SelectivityVector& /*rows*/,
      std::vector<VectorPtr>& /*args*/,
      const TypePtr& /*outputType*/,
      exec::EvalCtx& /*context*/,
      VectorPtr& /*result*/) const override {
    VELOX_UNREACHABLE();
  }
};

} // namespace

class FunctionMetadataTest : public ::testing::Test {
 protected:
  // Publishing a function never creates an instance, so the factory is never
  // called.
  static exec::rpc::AsyncRPCFunctionRegistry::Factory rpcFunctionFactory() {
    return []() -> std::shared_ptr<exec::rpc::AsyncRPCFunction> {
      VELOX_UNREACHABLE();
    };
  }

  static void SetUpTestSuite() {
    aggregate::prestosql::registerAllAggregateFunctions(kPrestoDefaultPrefix);
    window::prestosql::registerAllWindowFunctions(kPrestoDefaultPrefix);
    facebook::presto::functions::registerPrestoScalarFunctions(
        kPrestoDefaultPrefix, /*ignoreTimeZoneLabel=*/false);
    facebook::presto::functions::registerPrestoScalarFunctions(
        std::string{kSessionTimestampPrefix}, /*ignoreTimeZoneLabel=*/true);

    // An RPC function lives outside the scalar registry, so its declaration
    // reaches the coordinator only through AsyncRPCFunctionRegistry. The two
    // registrations below carry opposite determinism and null behaviour, so
    // the published values have to track each registration rather than come
    // from one place.
    exec::rpc::AsyncRPCFunctionRegistry::registerFunction(
        "test_rpc_function",
        rpcFunctionFactory(),
        {exec::FunctionSignatureBuilder()
             .returnType("varchar")
             .argumentType("varchar")
             .argumentType("bigint")
             .build()},
        exec::VectorFunctionMetadataBuilder()
            .deterministic(false)
            .defaultNullBehavior(false)
            .build());

    exec::rpc::AsyncRPCFunctionRegistry::registerFunction(
        "test_rpc_function_with_defaults",
        rpcFunctionFactory(),
        {exec::FunctionSignatureBuilder()
             .returnType("bigint")
             .argumentType("double")
             .build()});

    // A function name with both a simple and a vector implementation whose
    // null behaviors differ, like array_top_n. Each signature has to be
    // published with the null behavior of the implementation that registered
    // it.
    const auto mixedNullBehaviorName =
        kPrestoDefaultPrefix + "test_mixed_null_behavior";
    registerFunction<MixedNullBehaviorSimpleFunction, int64_t, int64_t>(
        {mixedNullBehaviorName});
    exec::registerVectorFunction(
        mixedNullBehaviorName,
        {exec::FunctionSignatureBuilder()
             .returnType("varchar")
             .argumentType("varchar")
             .build()},
        std::make_unique<MixedNullBehaviorVectorFunction>(),
        exec::VectorFunctionMetadataBuilder()
            .defaultNullBehavior(false)
            .build());
  }

  static void TearDownTestSuite() {
    exec::rpc::AsyncRPCFunctionRegistry::testingClear();
  }

  void SetUp() override {
    functionMetadata_ = getFunctionsMetadata(kPrestoDefaultPrefix, "presto");
  }

  void sortMetadataList(json::array_t& list) {
    for (auto& metadata : list) {
      // Sort constraint arrays for deterministic test comparisons.
      for (auto const& [key, val] : metadata.items()) {
        if (key.ends_with("Constraints") && metadata[key].is_array()) {
          std::sort(
              metadata[key].begin(),
              metadata[key].end(),
              [](const json& a, const json& b) { return a.dump() < b.dump(); });
        }
      }
    }
    std::sort(list.begin(), list.end(), [](const json& a, const json& b) {
      return folly::hasher<std::string>()(
                 a["functionKind"].dump() + a["paramTypes"].dump()) <
          folly::hasher<std::string>()(
                 b["functionKind"].dump() + b["paramTypes"].dump());
    });
  }

  void testFunction(
      const std::string& name,
      const std::string& expectedFile,
      size_t expectedSize) {
    json::array_t metadataList = functionMetadata_.at(name);
    EXPECT_EQ(metadataList.size(), expectedSize);
    std::string expectedStr = slurp(
        test::utils::getDataPath(
            "/github/presto-trunk/presto-native-execution/presto_cpp/main/functions/tests/data/",
            expectedFile));
    auto expected = json::parse(expectedStr);

    json::array_t expectedList = expected[name];
    sortMetadataList(expectedList);
    sortMetadataList(metadataList);
    for (auto i = 0; i < expectedSize; i++) {
      EXPECT_EQ(expectedList[i], metadataList[i]) << "Position: " << i;
    }
  }

  static void assertFunctionReturnType(
      const json& functionMetadata,
      const std::string& functionName,
      const json& paramTypes,
      const std::string& outputType) {
    ASSERT_TRUE(functionMetadata.contains(functionName));
    size_t numMatches = 0;
    for (const auto& signature : functionMetadata.at(functionName)) {
      if (signature["paramTypes"] == paramTypes) {
        ++numMatches;
        EXPECT_EQ(signature["outputType"], outputType);
      }
    }
    EXPECT_EQ(numMatches, 1);
  }

  json functionMetadata_;
};

TEST_F(FunctionMetadataTest, approxMostFrequent) {
  testFunction("approx_most_frequent", "ApproxMostFrequent.json", 8);
}

TEST_F(FunctionMetadataTest, arrayFrequency) {
  testFunction("array_frequency", "ArrayFrequency.json", 10);
}

TEST_F(FunctionMetadataTest, combinations) {
  testFunction("combinations", "Combinations.json", 11);
}

TEST_F(FunctionMetadataTest, covarSamp) {
  testFunction("covar_samp", "CovarSamp.json", 2);
}

TEST_F(FunctionMetadataTest, elementAt) {
  testFunction("element_at", "ElementAt.json", 3);
}

TEST_F(FunctionMetadataTest, greatest) {
  testFunction("greatest", "Greatest.json", 15);
}

TEST_F(FunctionMetadataTest, lead) {
  testFunction("lead", "Lead.json", 3);
}

TEST_F(FunctionMetadataTest, mod) {
  testFunction("mod", "Mod.json", 7);
}

TEST_F(FunctionMetadataTest, ntile) {
  testFunction("ntile", "Ntile.json", 1);
}

TEST_F(FunctionMetadataTest, setAgg) {
  testFunction("set_agg", "SetAgg.json", 1);
}

TEST_F(FunctionMetadataTest, stddevSamp) {
  testFunction("stddev_samp", "StddevSamp.json", 5);
}

TEST_F(FunctionMetadataTest, transformKeys) {
  testFunction("transform_keys", "TransformKeys.json", 1);
}

TEST_F(FunctionMetadataTest, variance) {
  testFunction("variance", "Variance.json", 5);
}

TEST_F(FunctionMetadataTest, rpcFunction) {
  testFunction("test_rpc_function", "TestRpcFunctions.json", 1);
  testFunction("test_rpc_function_with_defaults", "TestRpcFunctions.json", 1);
}

TEST_F(FunctionMetadataTest, mixedNullBehavior) {
  testFunction("test_mixed_null_behavior", "TestMixedNullBehavior.json", 2);
}

// Velox registers AT TIME ZONE only as a special form. The sidecar publishes
// it from the form in both modes: signatures from the form's signatures(),
// properties from its metadata().
TEST_F(FunctionMetadataTest, atTimezone) {
  struct Mode {
    std::string prefix;
    std::string catalog;
    std::string timestampResult;
  };
  for (const auto& [prefix, catalog, timestampResult] : std::vector<Mode>{
           // Legacy mode keeps the time zone label.
           {kPrestoDefaultPrefix, "presto", "timestamp with time zone"},
           // Non-legacy mode drops it.
           {std::string{kSessionTimestampPrefix}, "session", "timestamp"}}) {
    SCOPED_TRACE(catalog);
    const json metadata = getFunctionsMetadata(prefix, catalog);
    ASSERT_TRUE(metadata.contains("at_timezone"));
    ASSERT_EQ(metadata.at("at_timezone").size(), 3);
    assertFunctionReturnType(
        metadata,
        "at_timezone",
        json::array({"timestamp with time zone", "varchar"}),
        timestampResult);
    assertFunctionReturnType(
        metadata,
        "at_timezone",
        json::array({"timestamp", "varchar"}),
        timestampResult);
    assertFunctionReturnType(
        metadata,
        "at_timezone",
        json::array({"time with time zone", "varchar"}),
        "time with time zone");
    for (const auto& signature : metadata.at("at_timezone")) {
      EXPECT_EQ(signature["schema"], "default");
      EXPECT_EQ(
          signature["routineCharacteristics"]["determinism"], "DETERMINISTIC");
      EXPECT_EQ(
          signature["routineCharacteristics"]["nullCallClause"],
          "RETURNS_NULL_ON_NULL_INPUT");
    }
    EXPECT_FALSE(metadata.contains("at_timezone_convert"));
  }
}

TEST_F(FunctionMetadataTest, catalog) {
  // Test with the "presto" catalog that is registered in SetUpTestSuite
  std::string catalog = "presto";
  auto metadata = getFunctionsMetadata(kPrestoDefaultPrefix, catalog);

  // The result should be a JSON object with function names as keys
  ASSERT_TRUE(metadata.is_object());
  ASSERT_FALSE(metadata.empty());

  // Verify that common functions are present
  ASSERT_TRUE(metadata.contains("abs"));
  ASSERT_TRUE(metadata.contains("mod"));

  // Each function should have an array of signatures
  for (auto it = metadata.begin(); it != metadata.end(); ++it) {
    ASSERT_TRUE(it.value().is_array()) << "Function: " << it.key();
    ASSERT_FALSE(it.value().empty()) << "Function: " << it.key();

    // Each signature should have the required fields
    for (const auto& signature : it.value()) {
      ASSERT_TRUE(signature.contains("outputType")) << "Function: " << it.key();
      ASSERT_TRUE(signature.contains("paramTypes")) << "Function: " << it.key();
      ASSERT_TRUE(signature.contains("schema")) << "Function: " << it.key();
      ASSERT_TRUE(signature.contains("functionKind"))
          << "Function: " << it.key();

      // Schema should be "default" since we registered with "presto.default."
      // prefix
      EXPECT_EQ(signature["schema"], "default") << "Function: " << it.key();
    }
  }
}

TEST_F(FunctionMetadataTest, nonExistentCatalog) {
  auto metadata = getFunctionsMetadata(kPrestoDefaultPrefix, "nonexistent");

  // When no functions match, it returns a null JSON value or empty object
  // The default json() constructor creates a null value
  ASSERT_TRUE(metadata.is_null() || (metadata.is_object() && metadata.empty()));
}

// Types sent to the coordinator must be Presto type signatures. Velox
// Type::toString() prints ROW<a:BIGINT>, which the coordinator cannot parse.
TEST_F(FunctionMetadataTest, tableFunctionComplexTypeSignatures) {
  const auto rowType = ROW({"a", "b"}, {BIGINT(), VARCHAR()});
  const auto arrayOfRowType = ARRAY(ROW({"c"}, {DOUBLE()}));

  tvf::TableArgumentSpecList arguments;
  arguments.push_back(
      std::make_shared<tvf::ScalarArgumentSpecification>(
          "ROW_ARG", rowType, /*required=*/true));
  auto returnSpec =
      std::make_shared<tvf::DescribedTableReturnTypeSpecification>(
          std::make_shared<const tvf::Descriptor>(
              std::vector<std::string>{"r", "s"},
              std::vector<TypePtr>{rowType, arrayOfRowType}));
  const std::string name = "presto.default.row_type_signature_tvf";
  tvf::registerTableFunction(
      name, arguments, returnSpec, [](const auto&) { return nullptr; });

  const auto metadata = getTableValuedFunctionsMetadata();
  ASSERT_TRUE(metadata.contains("row_type_signature_tvf"));
  const auto text = metadata["row_type_signature_tvf"].dump();

  // Scalar argument type.
  EXPECT_NE(
      text.find("\"type\":\"row(a bigint,b varchar)\""), std::string::npos)
      << text;
  // Described return type fields, including a nested complex type.
  EXPECT_NE(text.find("row(a bigint,b varchar)"), std::string::npos) << text;
  EXPECT_NE(text.find("array(row(c double))"), std::string::npos) << text;
  EXPECT_EQ(text.find("ROW<"), std::string::npos) << text;
  EXPECT_EQ(text.find("ARRAY<"), std::string::npos) << text;
}

namespace {

// Records what a native TVF's analyze() receives for its scalar arguments.
struct SeenScalarArgs {
  std::unordered_map<std::string, TypePtr> types;
  std::unordered_map<std::string, vector_size_t> sizes;
  std::unordered_map<std::string, VectorPtr> values;
};

SeenScalarArgs& seenScalarArgs() {
  static SeenScalarArgs seen;
  return seen;
}

class ScalarArgProbeHandle : public tvf::TableFunctionHandle {
 public:
  std::string_view name() const override {
    return "ScalarArgProbeHandle";
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = "ScalarArgProbeHandle";
    return obj;
  }
};

} // namespace

// The type that analyze() sees for a scalar argument must be the declared
// logical type, not one inferred from the constant's physical type.
TEST_F(FunctionMetadataTest, tableFunctionScalarArgumentTypes) {
  memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  auto pool = memory::MemoryManager::getInstance()->addLeafPool();

  const auto decimalType = DECIMAL(5, 2);
  tvf::TableArgumentSpecList arguments;
  arguments.push_back(
      std::make_shared<tvf::ScalarArgumentSpecification>(
          "D", DATE(), /*required=*/true));
  arguments.push_back(
      std::make_shared<tvf::ScalarArgumentSpecification>(
          "N", decimalType, /*required=*/true));
  const std::string name = "presto.default.scalar_arg_probe";
  tvf::registerTableFunction(
      name,
      arguments,
      std::make_shared<tvf::GenericTableReturnTypeSpecification>(),
      [](const std::unordered_map<std::string, std::shared_ptr<tvf::Argument>>&
             args) {
        auto& seen = seenScalarArgs();
        for (const auto& [argName, arg] : args) {
          auto scalar = std::dynamic_pointer_cast<tvf::ScalarArgument>(arg);
          seen.types[argName] = scalar->rowType();
          seen.sizes[argName] = scalar->value()->size();
          seen.values[argName] = scalar->value();
        }
        auto analysis = std::make_unique<tvf::TableFunctionAnalysis>();
        analysis->tableFunctionHandle_ =
            std::make_shared<ScalarArgProbeHandle>();
        return analysis;
      });

  expression::VeloxToPrestoExprConverter converter(pool.get());
  auto makeScalar = [&](const TypePtr& type, const variant& value) {
    auto expr = converter.getRowExpression(
        std::make_shared<core::ConstantTypedExpr>(type, value));
    auto constant =
        std::dynamic_pointer_cast<protocol::ConstantExpression>(expr);
    auto argument = std::make_shared<protocol::ScalarArgument>();
    argument->nullableValue.serializable.type =
        expression::getTypeSignature(type);
    argument->nullableValue.serializable.block.data = constant->valueBlock.data;
    return argument;
  };

  protocol::ConnectorTableMetadata metadata;
  metadata.functionName = name;
  // 2020-01-01 is day 18262, and the unscaled value of 1.50 is 150.
  metadata.arguments["D"] = makeScalar(DATE(), variant(int32_t{18262}));
  metadata.arguments["N"] = makeScalar(decimalType, variant(int64_t{150}));

  json metadataJson;
  protocol::to_json(metadataJson, metadata);
  getAnalyzedTableValueFunction(metadataJson.dump(), pool.get());

  const auto& seen = seenScalarArgs();
  ASSERT_TRUE(seen.types.at("D")->equivalent(*DATE()));
  ASSERT_TRUE(seen.types.at("N")->equivalent(*decimalType));
  // The argument is a single constant, regardless of the size of its block.
  EXPECT_EQ(seen.sizes.at("D"), 1);
  EXPECT_EQ(seen.sizes.at("N"), 1);
  EXPECT_EQ(
      seen.values.at("D")->as<ConstantVector<int32_t>>()->valueAt(0), 18262);
  EXPECT_EQ(
      seen.values.at("N")->as<ConstantVector<int64_t>>()->valueAt(0), 150);
}

// analyze() may return null, or an analysis without a table function handle.
// Either must surface as a user error, not dereference a null pointer.
TEST_F(FunctionMetadataTest, tableFunctionNullAnalysisOrHandle) {
  memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  auto pool = memory::MemoryManager::getInstance()->addLeafPool();

  auto analyzeJson = [&](const std::string& name) {
    protocol::ConnectorTableMetadata metadata;
    metadata.functionName = name;
    json metadataJson;
    protocol::to_json(metadataJson, metadata);
    return metadataJson.dump();
  };

  const std::string nullAnalysis = "presto.default.null_analysis_tvf";
  tvf::registerTableFunction(
      nullAnalysis,
      {},
      std::make_shared<tvf::GenericTableReturnTypeSpecification>(),
      [](const auto&) { return nullptr; });
  VELOX_ASSERT_USER_THROW(
      getAnalyzedTableValueFunction(analyzeJson(nullAnalysis), pool.get()),
      "analyze() returned no analysis");

  const std::string nullHandle = "presto.default.null_handle_tvf";
  tvf::registerTableFunction(
      nullHandle,
      {},
      std::make_shared<tvf::GenericTableReturnTypeSpecification>(),
      [](const auto&) {
        return std::make_unique<tvf::TableFunctionAnalysis>();
      });
  VELOX_ASSERT_USER_THROW(
      getAnalyzedTableValueFunction(analyzeJson(nullHandle), pool.get()),
      "analyze() returned no table function handle");
}

namespace {
struct SeenTableKeys {
  std::vector<std::string> partitionKeys;
  std::vector<std::string> sortingKeys;
};

SeenTableKeys& seenTableKeys() {
  static SeenTableKeys seen;
  return seen;
}
} // namespace

// PARTITION BY and ORDER BY of a table argument must reach analyze().
TEST_F(FunctionMetadataTest, tableFunctionPartitionAndOrderKeys) {
  memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  auto pool = memory::MemoryManager::getInstance()->addLeafPool();

  tvf::TableArgumentSpecList arguments;
  arguments.push_back(
      std::make_shared<tvf::TableArgumentSpecification>(
          "INPUT",
          /*rowSemantics=*/false,
          /*pruneWhenEmpty=*/false,
          /*passThroughColumns=*/false));
  const std::string name = "presto.default.table_keys_probe";
  tvf::registerTableFunction(
      name,
      arguments,
      std::make_shared<tvf::GenericTableReturnTypeSpecification>(),
      [](const std::unordered_map<std::string, std::shared_ptr<tvf::Argument>>&
             args) {
        auto table =
            std::dynamic_pointer_cast<tvf::TableArgument>(args.at("INPUT"));
        auto& seen = seenTableKeys();
        seen.partitionKeys.clear();
        seen.sortingKeys.clear();
        for (const auto& key : table->partitionKeys()) {
          seen.partitionKeys.push_back(key->name());
        }
        for (const auto& key : table->sortingKeys()) {
          seen.sortingKeys.push_back(key->name());
        }
        auto analysis = std::make_unique<tvf::TableFunctionAnalysis>();
        analysis->tableFunctionHandle_ =
            std::make_shared<ScalarArgProbeHandle>();
        return analysis;
      });

  auto makeTable = [&](std::vector<std::string> partitionBy,
                       std::vector<std::string> orderBy) {
    auto argument = std::make_shared<protocol::TableArgument>();
    for (const auto& [fieldName, type] :
         {std::pair<std::string, std::string>{"a", "bigint"},
          {"B", "varchar"}}) {
      protocol::Field field;
      field.name = std::make_shared<std::string>(fieldName);
      field.type = std::make_shared<std::string>(type);
      argument->fields.push_back(field);
    }
    argument->partitionBy = std::move(partitionBy);
    argument->orderBy = std::move(orderBy);
    return argument;
  };
  auto analyze = [&](std::shared_ptr<protocol::TableArgument> argument) {
    protocol::ConnectorTableMetadata metadata;
    metadata.functionName = name;
    metadata.arguments["INPUT"] = argument;
    json metadataJson;
    protocol::to_json(metadataJson, metadata);
    getAnalyzedTableValueFunction(metadataJson.dump(), pool.get());
  };

  analyze(makeTable({"a"}, {"\"B\""}));
  EXPECT_EQ(seenTableKeys().partitionKeys, std::vector<std::string>{"a"});
  EXPECT_EQ(seenTableKeys().sortingKeys, std::vector<std::string>{"b"});

  analyze(makeTable({}, {}));
  EXPECT_TRUE(seenTableKeys().partitionKeys.empty());
  EXPECT_TRUE(seenTableKeys().sortingKeys.empty());

  VELOX_ASSERT_USER_THROW(
      analyze(makeTable({"missing"}, {})),
      "PARTITION BY column missing is not a column of the table argument");
}

namespace {
struct SeenDescriptor {
  std::vector<std::string> names;
  std::vector<TypePtr> types;
};

SeenDescriptor& seenDescriptor() {
  static SeenDescriptor seen;
  return seen;
}
} // namespace

// A partly typed DESCRIPTOR(a bigint, b) must reach analyze() as a descriptor
// with types, instead of tripping an internal check on the name/type counts.
TEST_F(FunctionMetadataTest, tableFunctionPartlyTypedDescriptor) {
  memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  auto pool = memory::MemoryManager::getInstance()->addLeafPool();

  tvf::TableArgumentSpecList arguments;
  arguments.push_back(
      std::make_shared<tvf::DescriptorArgumentSpecification>(
          "COLUMNS", nullptr, /*required=*/true));
  const std::string name = "presto.default.descriptor_probe";
  tvf::registerTableFunction(
      name,
      arguments,
      std::make_shared<tvf::GenericTableReturnTypeSpecification>(),
      [](const std::unordered_map<std::string, std::shared_ptr<tvf::Argument>>&
             args) {
        auto descriptor = std::dynamic_pointer_cast<tvf::DescriptorArgument>(
                              args.at("COLUMNS"))
                              ->descriptor();
        seenDescriptor().names = descriptor.names();
        seenDescriptor().types = descriptor.types();
        auto analysis = std::make_unique<tvf::TableFunctionAnalysis>();
        analysis->tableFunctionHandle_ =
            std::make_shared<ScalarArgProbeHandle>();
        return analysis;
      });

  auto analyze =
      [&](const std::vector<std::pair<std::string, std::string>>& fields) {
        auto descriptor = std::make_shared<protocol::Descriptor>();
        for (const auto& [fieldName, type] : fields) {
          protocol::Field field;
          field.name = std::make_shared<std::string>(fieldName);
          if (!type.empty()) {
            field.type = std::make_shared<std::string>(type);
          }
          descriptor->fields.push_back(field);
        }
        auto argument = std::make_shared<protocol::DescriptorArgument>();
        argument->descriptor = descriptor;
        protocol::ConnectorTableMetadata metadata;
        metadata.functionName = name;
        metadata.arguments["COLUMNS"] = argument;
        json metadataJson;
        protocol::to_json(metadataJson, metadata);
        getAnalyzedTableValueFunction(metadataJson.dump(), pool.get());
      };

  analyze({{"a", "bigint"}, {"b", ""}});
  EXPECT_EQ(seenDescriptor().names, (std::vector<std::string>{"a", "b"}));
  ASSERT_EQ(seenDescriptor().types.size(), 2);
  EXPECT_TRUE(seenDescriptor().types[0]->equivalent(*BIGINT()));

  analyze({{"a", ""}, {"b", ""}});
  EXPECT_EQ(seenDescriptor().names.size(), 2);
  EXPECT_TRUE(seenDescriptor().types.empty());
}

// A scalar argument of ARRAY, MAP or ROW type must reach analyze() as a
// single-row constant of that type. A variant cannot hold these values.
TEST_F(FunctionMetadataTest, tableFunctionComplexScalarArguments) {
  memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  auto pool = memory::MemoryManager::getInstance()->addLeafPool();

  const auto arrayType = ARRAY(DOUBLE());
  const auto mapType = MAP(VARCHAR(), BIGINT());
  const auto rowType = ROW({"a", "b"}, {BIGINT(), VARCHAR()});

  tvf::TableArgumentSpecList arguments;
  arguments.push_back(
      std::make_shared<tvf::ScalarArgumentSpecification>(
          "EMBEDDING", arrayType, /*required=*/true));
  arguments.push_back(
      std::make_shared<tvf::ScalarArgumentSpecification>(
          "M", mapType, /*required=*/true));
  arguments.push_back(
      std::make_shared<tvf::ScalarArgumentSpecification>(
          "R", rowType, /*required=*/true));
  const std::string name = "presto.default.complex_scalar_probe";
  static std::unordered_map<std::string, VectorPtr> seen;
  tvf::registerTableFunction(
      name,
      arguments,
      std::make_shared<tvf::GenericTableReturnTypeSpecification>(),
      [](const std::unordered_map<std::string, std::shared_ptr<tvf::Argument>>&
             args) {
        for (const auto& [argName, arg] : args) {
          seen[argName] =
              std::dynamic_pointer_cast<tvf::ScalarArgument>(arg)->value();
        }
        auto analysis = std::make_unique<tvf::TableFunctionAnalysis>();
        analysis->tableFunctionHandle_ =
            std::make_shared<ScalarArgProbeHandle>();
        return analysis;
      });

  // The coordinator sends the single value as a serialized block. Serialize it
  // directly, because the expression converter turns constant ROW values into
  // ROW_CONSTRUCTOR calls instead of constants.
  serializer::presto::PrestoVectorSerde serde;
  auto makeScalar = [&](const TypePtr& type, const VectorPtr& vector) {
    std::ostringstream output;
    serde.serializeSingleColumn(vector, nullptr, pool.get(), &output);
    const auto serialized = output.str();
    auto argument = std::make_shared<protocol::ScalarArgument>();
    argument->nullableValue.serializable.type =
        expression::getTypeSignature(type);
    argument->nullableValue.serializable.block.data =
        encoding::Base64::encode(serialized.c_str(), serialized.size());
    return argument;
  };

  auto embedding = BaseVector::createConstant(
      arrayType,
      variant::array({variant(0.5), variant(1.5), variant(2.5)}),
      1,
      pool.get());
  auto map = BaseVector::createConstant(
      mapType,
      variant::map(
          {{variant("x"), variant(int64_t{1})},
           {variant("y"), variant(int64_t{2})}}),
      1,
      pool.get());
  auto row = BaseVector::createConstant(
      rowType,
      variant::row({variant(int64_t{7}), variant("seven")}),
      1,
      pool.get());

  protocol::ConnectorTableMetadata metadata;
  metadata.functionName = name;
  metadata.arguments["EMBEDDING"] = makeScalar(arrayType, embedding);
  metadata.arguments["M"] = makeScalar(mapType, map);
  metadata.arguments["R"] = makeScalar(rowType, row);
  json metadataJson;
  protocol::to_json(metadataJson, metadata);
  getAnalyzedTableValueFunction(metadataJson.dump(), pool.get());

  for (const auto& [argName, expected] :
       std::vector<std::pair<std::string, VectorPtr>>{
           {"EMBEDDING", embedding}, {"M", map}, {"R", row}}) {
    const auto& actual = seen.at(argName);
    ASSERT_EQ(actual->size(), 1) << argName;
    ASSERT_TRUE(actual->type()->equivalent(*expected->type())) << argName;
    EXPECT_FALSE(actual->isNullAt(0)) << argName;
    EXPECT_EQ(actual->toString(0), expected->toString(0)) << argName;
  }
}
