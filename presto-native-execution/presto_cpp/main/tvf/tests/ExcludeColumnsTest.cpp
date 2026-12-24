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

#include <numeric>

#include "presto_cpp/main/tvf/exec/TableFunctionOperator.h"
#include "presto_cpp/main/tvf/exec/TableFunctionTranslator.h"
#include "presto_cpp/main/tvf/functions/TableFunctionsRegistration.h"
#include "presto_cpp/main/tvf/tests/PlanBuilder.h"

#include "velox/core/PlanNode.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/parse/TypeResolver.h"

using namespace facebook::presto::tvf;

namespace facebook::velox::exec::test {
class ExcludeColumnsTest : public OperatorTestBase {
 protected:
  void SetUp() override {
    exec::test::OperatorTestBase::SetUp();
  }

  ExcludeColumnsTest() {
    functions::prestosql::registerAllScalarFunctions();
    aggregate::prestosql::registerAllAggregateFunctions();
    registerAllTableFunctions("");
    parse::registerTypeResolver();

    Type::registerSerDe();
    core::PlanNode::registerSerDe();
    core::ITypedExpr::registerSerDe();

    // This code is added in PrestoToVeloxQueryPlan.
    auto& registry = DeserializationWithContextRegistryForSharedPtr();
    registry.Register(
        "TableFunctionProcessorNode",
        presto::tvf::TableFunctionProcessorNode::create);

    velox::exec::Operator::registerOperator(
        std::make_unique<TableFunctionTranslator>());
  }
};

TEST_F(ExcludeColumnsTest, basic) {
  auto data = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeFlatVector<int32_t>({10, 20, 30}),
      makeConstant(true, 3),
  });
  auto type = asRowType(data->type());

  std::unordered_map<std::string, std::shared_ptr<Argument>> args;
  std::vector<std::string> excludeColumnNames = {"c0"};
  auto excludeColumnsDesc = std::make_shared<Descriptor>(excludeColumnNames);
  auto excludeColumnsArg =
      std::make_shared<DescriptorArgument>(excludeColumnsDesc);
  args.insert({"COLUMNS", excludeColumnsArg});
  auto inputDesc = std::make_shared<TableArgument>(type);
  args.insert({"INPUT", inputDesc});

  auto plan = exec::test::PlanBuilder()
                  .values({data})
                  .addNode(addTvfNode("exclude_columns", args))
                  .planNode();
  auto expected = makeRowVector({
      makeFlatVector<int32_t>({10, 20, 30}),
      makeConstant(true, 3),
  });
  assertQuery(plan, expected);
}

namespace {
std::unordered_map<std::string, std::shared_ptr<Argument>> excludeArgs(
    const RowTypePtr& type,
    const std::vector<std::string>& excluded) {
  std::unordered_map<std::string, std::shared_ptr<Argument>> args;
  args.insert(
      {"COLUMNS",
       std::make_shared<DescriptorArgument>(
           std::make_shared<Descriptor>(excluded))});
  args.insert({"INPUT", std::make_shared<TableArgument>(type)});
  return args;
}
} // namespace

TEST_F(ExcludeColumnsTest, nulls) {
  auto data = makeRowVector({
      makeNullableFlatVector<int64_t>({1, std::nullopt, 3}),
      makeNullableFlatVector<int32_t>({std::nullopt, 20, std::nullopt}),
      makeNullableFlatVector<std::string>({"a", std::nullopt, "c"}),
  });
  auto args = excludeArgs(asRowType(data->type()), {"c1"});
  auto plan = exec::test::PlanBuilder()
                  .values({data})
                  .addNode(addTvfNode("exclude_columns", args))
                  .planNode();
  assertQuery(
      plan,
      makeRowVector({
          makeNullableFlatVector<int64_t>({1, std::nullopt, 3}),
          makeNullableFlatVector<std::string>({"a", std::nullopt, "c"}),
      }));
}

TEST_F(ExcludeColumnsTest, multipleBatches) {
  std::vector<RowVectorPtr> batches;
  std::vector<int64_t> all;
  for (auto b = 0; b < 3; ++b) {
    auto values = std::vector<int64_t>(2000);
    std::iota(values.begin(), values.end(), b * 2000);
    all.insert(all.end(), values.begin(), values.end());
    batches.push_back(makeRowVector({
        makeFlatVector<int64_t>(values),
        makeFlatVector<int32_t>(2000, [](auto row) { return row; }),
    }));
  }
  auto args = excludeArgs(asRowType(batches[0]->type()), {"c1"});
  auto plan = exec::test::PlanBuilder()
                  .values(batches)
                  .addNode(addTvfNode("exclude_columns", args))
                  .planNode();
  assertQuery(plan, makeRowVector({makeFlatVector<int64_t>(all)}));
}

TEST_F(ExcludeColumnsTest, emptyInput) {
  auto data = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeFlatVector<int32_t>({10, 20, 30}),
  });
  auto args = excludeArgs(asRowType(data->type()), {"c1"});
  auto plan = exec::test::PlanBuilder()
                  .values({data})
                  .filter("c0 < 0")
                  .addNode(addTvfNode("exclude_columns", args))
                  .planNode();
  assertQuery(plan, makeRowVector({makeFlatVector<int64_t>({})}));
}
} // namespace facebook::velox::exec::test
