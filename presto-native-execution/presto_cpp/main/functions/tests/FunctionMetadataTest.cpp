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
#include "presto_cpp/main/types/tests/TestUtils.h"
#include "velox/expression/FunctionCallToSpecialForm.h"
#include "velox/expression/SpecialFormRegistry.h"
#include "velox/expression/VectorFunction.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/Macros.h"
#include "velox/functions/Registerer.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/functions/prestosql/types/TimeWithTimezoneType.h"
#include "velox/functions/prestosql/types/TimestampWithTimeZoneType.h"
#include "velox/functions/prestosql/window/WindowFunctionsRegistration.h"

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

// Stands in for Velox's AT TIME ZONE special form, which has no scalar
// registration. Result types follow 'ignoreTimeZoneLabel'. Publishing a
// function never evaluates it.
class AtTimezoneSpecialForm : public exec::FunctionCallToSpecialForm {
 public:
  explicit AtTimezoneSpecialForm(bool ignoreTimeZoneLabel)
      : ignoreTimeZoneLabel_{ignoreTimeZoneLabel} {}

  TypePtr resolveType(const std::vector<TypePtr>& argTypes) override {
    VELOX_CHECK_EQ(argTypes.size(), 2);
    if (isTimeWithTimeZone(argTypes[0])) {
      return argTypes[0];
    }
    if (ignoreTimeZoneLabel_) {
      return TIMESTAMP();
    }
    return TIMESTAMP_WITH_TIME_ZONE();
  }

  exec::ExprPtr constructSpecialForm(
      const TypePtr& /*type*/,
      std::vector<exec::ExprPtr>&& /*compiledChildren*/,
      bool /*trackCpuUsage*/,
      const core::QueryConfig& /*config*/) override {
    VELOX_UNREACHABLE();
  }

  // Deterministic with default null behavior, matching the values the
  // metadata test expects for this stand-in form.
  exec::VectorFunctionMetadata metadata() const override {
    return exec::VectorFunctionMetadata{};
  }

 private:
  const bool ignoreTimeZoneLabel_;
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

  // Stands in for a scalar that shares an RPC function's name. Publishing a
  // function never evaluates it.
  class UnreachableFunction : public exec::VectorFunction {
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

    // AT TIME ZONE registered only as a special form, one catalog per mode.
    exec::registerFunctionCallToSpecialForm(
        "legacy_form.default.at_timezone",
        std::make_unique<AtTimezoneSpecialForm>(
            /*ignoreTimeZoneLabel=*/false));
    exec::registerFunctionCallToSpecialForm(
        "new_form.default.at_timezone",
        std::make_unique<AtTimezoneSpecialForm>(/*ignoreTimeZoneLabel=*/true));

    // A scalar and an RPC function under one name: the scalar evaluates the
    // calls that are not moved into an RPC node. The two declare different
    // determinism, so the published entry shows which one it came from.
    exec::registerVectorFunction(
        kPrestoDefaultPrefix + "test_rpc_function_with_scalar",
        {exec::FunctionSignatureBuilder()
             .returnType("boolean")
             .argumentType("varchar")
             .build()},
        std::make_unique<UnreachableFunction>());
    exec::rpc::AsyncRPCFunctionRegistry::registerFunction(
        "test_rpc_function_with_scalar",
        rpcFunctionFactory(),
        {exec::FunctionSignatureBuilder()
             .returnType("boolean")
             .argumentType("varchar")
             .build()},
        exec::VectorFunctionMetadataBuilder().deterministic(false).build());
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

TEST_F(FunctionMetadataTest, atTimezone) {
  assertFunctionReturnType(
      functionMetadata_,
      "at_timezone",
      json::array({"timestamp", "varchar"}),
      "timestamp with time zone");
  assertFunctionReturnType(
      functionMetadata_,
      "at_timezone",
      json::array({"timestamp with time zone", "varchar"}),
      "timestamp with time zone");

  const json sessionTimestampMetadata =
      getFunctionsMetadata(std::string{kSessionTimestampPrefix}, "session");
  assertFunctionReturnType(
      sessionTimestampMetadata,
      "at_timezone",
      json::array({"timestamp", "varchar"}),
      "timestamp");
  assertFunctionReturnType(
      sessionTimestampMetadata,
      "at_timezone",
      json::array({"timestamp with time zone", "varchar"}),
      "timestamp");
  EXPECT_FALSE(functionMetadata_.contains("at_timezone_convert"));
  EXPECT_FALSE(sessionTimestampMetadata.contains("at_timezone_convert"));
}

TEST_F(FunctionMetadataTest, atTimezoneSpecialForm) {
  for (const auto& [catalog, timestampResult] :
       std::vector<std::pair<std::string, std::string>>{
           {"legacy_form", "timestamp with time zone"},
           {"new_form", "timestamp"}}) {
    SCOPED_TRACE(catalog);
    const json metadata = getFunctionsMetadata(kPrestoDefaultPrefix, catalog);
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
  }
}

TEST_F(FunctionMetadataTest, rpcFunctionSharingNameWithScalar) {
  const json::array_t metadataList =
      functionMetadata_.at("test_rpc_function_with_scalar");
  ASSERT_EQ(metadataList.size(), 1);
  const auto& metadata = metadataList[0];
  EXPECT_EQ(metadata["isRpcFunction"], true);
  EXPECT_EQ(metadata["outputType"], "boolean");
  EXPECT_EQ(
      metadata["routineCharacteristics"]["determinism"], "NOT_DETERMINISTIC");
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
