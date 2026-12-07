# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Test-only plugin loaded through plugin.dir. Built only on request, so a
# default build never produces or installs it. It resolves Velox and cuDF
# symbols from presto_server at load time and must not link Velox libraries.
add_library(
  presto_cudf_cpu_exchange_adapter_plugin
  SHARED
  EXCLUDE_FROM_ALL
  CudfCpuExchangeAdapterPlugin.cpp
)
target_link_libraries(presto_cudf_cpu_exchange_adapter_plugin PRIVATE fmt::fmt ${GLOG})
if(NOT APPLE)
  target_link_options(presto_cudf_cpu_exchange_adapter_plugin PRIVATE "-Wl,--exclude-libs,ALL")
endif()
