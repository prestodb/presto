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

#include "presto_cpp/main/tvf/functions/TableFunctionsRegistration.h"
#include "presto_cpp/main/tvf/tests/PlanBuilder.h"

#include "velox/core/PlanNode.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/parse/TypeResolver.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::presto::tvf;

namespace facebook::velox::exec::test {
class PlanNodeSerdeTest : public testing::Test,
                          public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  PlanNodeSerdeTest() {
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

    data_ = {makeRowVector({
        makeFlatVector<int64_t>({1, 2, 3}),
        makeFlatVector<int32_t>({10, 20, 30}),
        makeConstant(true, 3),
    })};
    type_ = asRowType(data_[0]->type());
  }

  void testSerde(const core::PlanNodePtr& plan) {
    auto serialized = plan->serialize();

    auto copy =
        velox::ISerializable::deserialize<core::PlanNode>(serialized, pool());

    LOG(INFO) << "\nplan->toString" << plan->toString(true, true) << "\n";
    LOG(INFO) << "\ncopy->toString" << copy->toString(true, true) << "\n";
    ASSERT_EQ(plan->toString(true, true), copy->toString(true, true));
    // toString() omits the handle, function name, pruneWhenEmpty, required
    // columns, marker channels and pass-through columns, so compare the
    // serialized form to detect a field lost in the round trip.
    ASSERT_EQ(plan->serialize(), copy->serialize());
  }

  std::vector<RowVectorPtr> data_;
  RowTypePtr type_;
};

TEST_F(PlanNodeSerdeTest, excludeColumns) {
  std::unordered_map<std::string, std::shared_ptr<Argument>> args;
  std::vector<std::string> excludeColumnNames = {"c0"};
  auto excludeColumnsNamesDesc =
      std::make_shared<Descriptor>(excludeColumnNames);
  auto excludeColumnsArg =
      std::make_shared<DescriptorArgument>(excludeColumnsNamesDesc);
  args.insert({"COLUMNS", excludeColumnsArg});
  auto inputDesc = std::make_shared<TableArgument>(type_);
  args.insert({"INPUT", inputDesc});
  auto plan = exec::test::PlanBuilder()
                  .values(data_, true)
                  .addNode(addTvfNode("exclude_columns", args))
                  .planNode();
  testSerde(plan);
}

TEST_F(PlanNodeSerdeTest, sequence) {
  std::unordered_map<std::string, std::shared_ptr<Argument>> args;
  args.insert(
      {"START",
       std::make_shared<ScalarArgument>(
           BIGINT(), makeConstant(static_cast<int64_t>(1), 1, BIGINT()))});
  args.insert(
      {"STOP",
       std::make_shared<ScalarArgument>(
           BIGINT(), makeConstant(static_cast<int64_t>(10), 1, BIGINT()))});
  args.insert(
      {"STEP",
       std::make_shared<ScalarArgument>(
           BIGINT(), makeConstant(static_cast<int64_t>(1), 1, BIGINT()))});
  auto plan = exec::test::PlanBuilder()
                  .addNode(addTvfNode("sequence", args))
                  .planNode();
  testSerde(plan);
}

// Exercises every field of the node, including the ones that the plan builder
// helper leaves empty.
TEST_F(PlanNodeSerdeTest, allFields) {
  std::unordered_map<std::string, std::shared_ptr<Argument>> args;
  args.insert(
      {"COLUMNS",
       std::make_shared<DescriptorArgument>(
           std::make_shared<Descriptor>(std::vector<std::string>{"c0"}))});
  args.insert({"INPUT", std::make_shared<TableArgument>(type_)});
  auto base = std::dynamic_pointer_cast<const TableFunctionProcessorNode>(
      exec::test::PlanBuilder()
          .values(data_, true)
          .addNode(addTvfNode("exclude_columns", args))
          .planNode());
  ASSERT_NE(base, nullptr);

  auto field = [&](const std::string& name) {
    return std::make_shared<core::FieldAccessTypedExpr>(
        type_->findChild(name), name);
  };
  const auto kUnsetIndex = static_cast<column_index_t>(-1);
  auto plan = std::make_shared<TableFunctionProcessorNode>(
      "tvf",
      base->functionName(),
      base->handle(),
      std::vector<core::FieldAccessTypedExprPtr>{field("c0")},
      std::vector<core::FieldAccessTypedExprPtr>{field("c1")},
      std::vector<core::SortOrder>{core::kDescNullsFirst},
      /*pruneWhenEmpty=*/true,
      base->outputType(),
      std::vector<std::vector<column_index_t>>{{0, 2}, {1}},
      std::vector<std::pair<column_index_t, column_index_t>>{{1, 2}, {0, 1}},
      std::vector<TableFunctionProcessorNode::PassThroughColumnSpecification>{
          {true, 0, 0, kUnsetIndex}, {false, 1, 1, 2}, {false, 2, 3, 2}},
      base->sources());
  testSerde(plan);

  // The round trip preserves the values, not only the shape.
  auto copy = std::dynamic_pointer_cast<const TableFunctionProcessorNode>(
      velox::ISerializable::deserialize<core::PlanNode>(
          plan->serialize(), pool()));
  ASSERT_NE(copy, nullptr);
  ASSERT_EQ(copy->passThroughColumns().size(), 3);
  EXPECT_EQ(copy->passThroughColumns()[0].indexChannel(), kUnsetIndex);
  EXPECT_TRUE(copy->passThroughColumns()[0].isPartitioningColumn());
  EXPECT_EQ(copy->passThroughColumns()[2].outputChannel(), 3);
  EXPECT_TRUE(copy->pruneWhenEmpty());
  EXPECT_EQ(copy->markerChannels().size(), 2);
}
} // namespace facebook::velox::exec::test
