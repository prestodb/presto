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

// Test-only plugin for presto_server's plugin.dir loader. It lets a cuDF
// worker without a GPU exchange run with cudf.allow_cpu_fallback=false: the
// remote Exchange and MergeExchange operators stay on the CPU, and the cuDF
// driver adapter no longer counts them as failed GPU replacements.
//
// The adapter registry is resolved from presto_server when the library is
// loaded. The library must not link velox_cudf_exec or any other library that
// defines the registry: a private copy would accept the adapter and never
// consult it.

#include <glog/logging.h>

#include "velox/common/base/Exceptions.h"
#include "velox/exec/OperatorType.h"
#include "velox/experimental/cudf/exec/OperatorAdapters.h"
#include "velox/experimental/cudf/exec/ToCudf.h"

namespace facebook::presto {
namespace {

using velox::cudf_velox::OperatorAdapter;

/// Keeps remote Exchange and MergeExchange on the CPU without counting them
/// as failed GPU replacements. Operators are matched by type name, which does
/// not depend on RTTI across the library boundary. MergeExchange derives from
/// Merge, not Exchange.
class CpuExchangeAdapter : public OperatorAdapter {
 public:
  CpuExchangeAdapter() : OperatorAdapter("CpuExchange") {}

  bool canHandle(const velox::exec::Operator* op) const override {
    const auto& type = op->operatorType();
    return type == velox::exec::OperatorType::kExchange ||
        type == velox::exec::OperatorType::kMergeExchange;
  }

  bool canRunOnGPU(
      const velox::exec::Operator* /*op*/,
      const velox::core::PlanNodePtr& /*planNode*/,
      velox::exec::DriverCtx* /*ctx*/) const override {
    return false;
  }

  bool acceptsGpuInput() const override {
    return false;
  }

  bool producesGpuOutput() const override {
    return false;
  }

  std::vector<std::unique_ptr<velox::exec::Operator>> createReplacements(
      const velox::exec::Operator* /*op*/,
      const velox::core::PlanNodePtr& /*planNode*/,
      velox::exec::DriverCtx* /*ctx*/,
      int32_t /*operatorId*/) const override {
    return {};
  }

  bool keepOperator() const override {
    return true;
  }
};

} // namespace
} // namespace facebook::presto

extern "C" {
// Entry point called by the plugin.dir loader. presto_server registers cuDF,
// which resets the adapter registry, before it loads plugins.
void registerExtensions() {
  namespace cudf_velox = facebook::velox::cudf_velox;
  VELOX_CHECK(
      cudf_velox::cudfIsRegistered(),
      "The cuDF CPU exchange adapter plugin requires cudf.enabled=true");
  auto& registry = cudf_velox::OperatorAdapterRegistry::getInstance();
  VELOX_CHECK(
      !registry.getAdapters().empty(),
      "The cuDF operator adapter registry is empty; the plugin must use the "
      "registry of presto_server, not a private copy");
  registry.registerAdapter(
      std::make_unique<facebook::presto::CpuExchangeAdapter>());
  LOG(INFO) << "cuDF CPU exchange adapter plugin registered: Exchange and "
            << "MergeExchange stay on the CPU";
}
}
