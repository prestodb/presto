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
.PHONY: all cmake build cmake-and-build clean debug release unittest submodules velox-submodule

BUILD_BASE_DIR=_build
BUILD_DIR=release
BUILD_TYPE=Release
TREAT_WARNINGS_AS_ERRORS ?= 1
ENABLE_WALL ?= 1
NUM_THREADS ?= $(shell getconf _NPROCESSORS_CONF 2>/dev/null || echo 1)
CPU_TARGET ?= "avx"
CMAKE_PREFIX_PATH ?= "/usr/local"
PRESTOCPP_ROOT_DIR="$(shell pwd)"
PYTHON_VENV ?= .venv

EXTRA_CMAKE_FLAGS ?= ""

# Define comma for use in substitution
comma := ,

# Comma-separated optional features
PRESTO_OPTIONAL_FEATURES ?=

# Process comma-separated features
ifneq ($(PRESTO_OPTIONAL_FEATURES),)
  # Convert comma-separated list to space-separated and strip whitespace
  FEATURES_LIST := $(subst $(comma), ,$(PRESTO_OPTIONAL_FEATURES))
  FEATURES_LIST := $(strip $(FEATURES_LIST))
  # Further strip whitespace from each individual feature
  FEATURES_LIST := $(foreach feature,$(FEATURES_LIST),$(strip $(feature)))

  # Validate features
  VALID_FEATURES := s3 hdfs gcs abfs parquet cudf remote-functions jwt arrow-flight spatial no-parquet no-spatial
  INVALID_FEATURES := $(filter-out $(VALID_FEATURES),$(FEATURES_LIST))

  ifneq ($(INVALID_FEATURES),)
    $(error Invalid features in PRESTO_OPTIONAL_FEATURES: $(INVALID_FEATURES). Valid features are: $(VALID_FEATURES))
  endif

  # Conflict detection
  ifneq ($(and $(filter parquet,$(FEATURES_LIST)),$(filter no-parquet,$(FEATURES_LIST))),)
    $(error Conflicting features: both 'parquet' and 'no-parquet' specified in PRESTO_OPTIONAL_FEATURES)
  endif
  ifneq ($(and $(filter spatial,$(FEATURES_LIST)),$(filter no-spatial,$(FEATURES_LIST))),)
    $(error Conflicting features: both 'spatial' and 'no-spatial' specified in PRESTO_OPTIONAL_FEATURES)
  endif

  # Map features to CMake flags
  ifneq ($(filter s3,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_S3=ON
  endif

  ifneq ($(filter hdfs,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_HDFS=ON
  endif

  ifneq ($(filter gcs,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_GCS=ON
  endif

  ifneq ($(filter abfs,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_ABFS=ON
  endif

  ifneq ($(filter parquet,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_PARQUET=ON
  endif

  ifneq ($(filter cudf,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_CUDF=ON
  endif

  ifneq ($(filter remote-functions,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_REMOTE_FUNCTIONS=ON
  endif

  ifneq ($(filter jwt,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_JWT=ON
  endif

  ifneq ($(filter arrow-flight,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_ARROW_FLIGHT_CONNECTOR=ON
  endif

  ifneq ($(filter spatial,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_SPATIAL=ON
  endif

  # Disable default-ON features
  ifneq ($(filter no-parquet,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_PARQUET=OFF
  endif

  ifneq ($(filter no-spatial,$(FEATURES_LIST)),)
    EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_SPATIAL=OFF
  endif
endif

define deprecate_message
  $(eval $@_VAR_NAME = $(1))
  $(warning ${$@_VAR_NAME} environment variable is deprecated and will be removed in the future. Use EXTRA_CMAKE_FLAGS.)
endef

ifeq ($(PRESTO_ENABLE_PARQUET), ON)
  EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_PARQUET=ON
  output := $(call deprecate_message,"PRESTO_ENABLE_PARQUET")
endif
ifeq ($(PRESTO_ENABLE_S3), ON)
  EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_S3=ON
  output := $(call deprecate_message,"PRESTO_ENABLE_S3")
endif
ifeq ($(PRESTO_ENABLE_HDFS), ON)
  EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_HDFS=ON
  output := $(call deprecate_message,"PRESTO_ENABLE_HDFS")
endif
ifeq ($(PRESTO_ENABLE_REMOTE_FUNCTIONS), ON)
  EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_REMOTE_FUNCTIONS=ON
  output := $(call deprecate_message,"PRESTO_ENABLE_REMOTE_FUNCTIONS")
endif
ifeq ($(PRESTO_ENABLE_JWT), ON)
  EXTRA_CMAKE_FLAGS += -DPRESTO_ENABLE_JWT=ON
  output := $(call deprecate_message,"PRESTO_ENABLE_JWT")
endif
ifneq ($(PRESTO_STATS_REPORTER_TYPE),)
  EXTRA_CMAKE_FLAGS += -DPRESTO_STATS_REPORTER_TYPE=$(PRESTO_STATS_REPORTER_TYPE)
  output := $(call deprecate_message,"PRESTO_STATS_REPORTER_TYPE")
endif
ifneq ($(PRESTO_MEMORY_CHECKER_TYPE),)
  EXTRA_CMAKE_FLAGS += -DPRESTO_MEMORY_CHECKER_TYPE=$(PRESTO_MEMORY_CHECKER_TYPE)
  output := $(call deprecate_message,"PRESTO_MEMORY_CHECKER_TYPE")
endif

CMAKE_FLAGS := -DTREAT_WARNINGS_AS_ERRORS=${TREAT_WARNINGS_AS_ERRORS}
CMAKE_FLAGS += -DENABLE_ALL_WARNINGS=${ENABLE_WALL}
CMAKE_FLAGS += -DCMAKE_PREFIX_PATH=$(CMAKE_PREFIX_PATH)
CMAKE_FLAGS += -DCMAKE_BUILD_TYPE=$(BUILD_TYPE)

ifdef CUDA_ARCHITECTURES
CMAKE_FLAGS += -DCMAKE_CUDA_ARCHITECTURES="$(CUDA_ARCHITECTURES)"
endif
ifdef CUDA_COMPILER
CMAKE_FLAGS += -DCMAKE_CUDA_COMPILER="$(CUDA_COMPILER)"
endif
ifdef CUDA_FLAGS
CMAKE_FLAGS += -DCMAKE_CUDA_FLAGS="$(CUDA_FLAGS)"
endif

SHELL := /bin/bash

# Use Ninja if available. If Ninja is used, pass through parallelism control flags.
USE_NINJA ?= 1
ifeq ($(USE_NINJA), 1)
ifneq ($(shell which ninja), )
CMAKE_FLAGS += -GNinja -DMAX_LINK_JOBS=$(MAX_LINK_JOBS) -DMAX_HIGH_MEM_JOBS=$(MAX_HIGH_MEM_JOBS)
endif
endif

ifndef USE_CCACHE
ifneq ($(shell which ccache), )
CMAKE_FLAGS += -DCMAKE_C_COMPILER_LAUNCHER=ccache
CMAKE_FLAGS += -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
CMAKE_FLAGS += -DCMAKE_CUDA_COMPILER_LAUNCHER=ccache
endif
endif

all: release			#: Build the release version

clean:					#: Delete all build artifacts
	rm -rf $(BUILD_BASE_DIR)

velox-submodule:		#: Check out code for velox submodule
	git submodule sync --recursive && \
	git submodule update --init --recursive

submodules: velox-submodule

cmake: submodules		#: Use CMake to create a Makefile build system
	cmake -B "$(BUILD_BASE_DIR)/$(BUILD_DIR)" $(FORCE_COLOR) $(CMAKE_FLAGS) $(EXTRA_CMAKE_FLAGS)

build:					#: Build the software based in BUILD_DIR and BUILD_TYPE variables
	cmake --build $(BUILD_BASE_DIR)/$(BUILD_DIR) -j $(NUM_THREADS)

debug:					#: Build with debugging symbols
	$(MAKE) cmake BUILD_DIR=debug BUILD_TYPE=Debug && \
	$(MAKE) build BUILD_DIR=debug

release:				#: Build the release version
	$(MAKE) cmake BUILD_DIR=release BUILD_TYPE=Release && \
	$(MAKE) build BUILD_DIR=release

cmake-and-build:			#: cmake and build without updating submodules which requires git
	cmake -B "$(BUILD_BASE_DIR)/$(BUILD_DIR)" $(FORCE_COLOR) $(CMAKE_FLAGS) $(EXTRA_CMAKE_FLAGS) && \
	cmake --build $(BUILD_BASE_DIR)/$(BUILD_DIR) -j $(NUM_THREADS)

unittest: debug			#: Build with debugging and run unit tests
	cd $(BUILD_BASE_DIR)/debug && ctest -j $(NUM_THREADS) --output-on-failure --exclude-regex ^velox.*

presto_protocol:		#: Build the presto_protocol serde library
	cd presto_cpp/presto_protocol; $(MAKE) presto_protocol

TypeSignature:		#: Build the Presto TypeSignature parser
	cd presto_cpp/main/types; $(MAKE) TypeSignature

help:					#: Show the help messages
	@cat $(firstword $(MAKEFILE_LIST)) | \
	awk '/^[-a-z]+:/' | \
	awk -F: '{ printf("%-20s   %s\n", $$1, $$NF) }'
