# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build System

Envoy uses Bazel as its build system. The repository requires Bazelisk (recommended) or Bazel directly.

### Common Build Commands

```bash
# Build Envoy (optimized)
bazel build -c opt envoy

# Build Envoy (debug with symbols)
bazel build -c dbg envoy

# Build statically linked binary
bazel build -c opt //source/exe:envoy-static

# Run the built binary
$(bazel info bazel-genfiles)/source/exe/envoy-static --config-path /path/to/config.yaml
```

### Testing Commands

```bash
# Run all tests
bazel test //test/...

# Run specific test
bazel test //test/common/http:async_client_impl_test

# Run tests with verbose output
bazel test --test_output=streamed //test/common/http:async_client_impl_test

# Run tests with trace logging
bazel test --test_output=streamed //test/common/http:async_client_impl_test --test_arg="-l trace"

# Run a single test (for debugging)
bazel build -c dbg //test/common/http:async_client_impl_test
bazel build -c dbg //test/common/http:async_client_impl_test.dwp
gdb bazel-bin/test/common/http/async_client_impl_test

# IPv4/IPv6 test control
bazel test //test/... --test_env=ENVOY_IP_TEST_VERSIONS=v4only
bazel test //test/... --test_env=ENVOY_IP_TEST_VERSIONS=v6only
```

### Common Configurations

```bash
# Clang with libc++
bazel build --config=libc++ envoy

# ASAN (Address Sanitizer)
bazel test -c dbg --config=asan //test/...
bazel test -c dbg --config=clang-asan //test/...

# TSAN (Thread Sanitizer)
bazel test -c dbg --config=docker-tsan //test/...

# MSAN (Memory Sanitizer)
bazel test -c dbg --config=docker-msan //test/...

# Docker sandbox build
bazel build envoy --config=docker-clang

# Size-optimized build
bazel build envoy --config=sizeopt
```

### Code Quality Commands

```bash
# Format check
bazel run //tools/code_format:check_format -- check

# Format fix
bazel run //tools/code_format:check_format -- fix

# Spelling check
./tools/spelling/check_spelling_pedantic.py check
./tools/spelling/check_spelling_pedantic.py fix

# Generate compilation database (for IDE/tooling)
TEST_TMPDIR=/tmp tools/gen_compilation_database.py
# On macOS:
tools/gen_compilation_database.py --exclude_contrib
```

### Coverage

```bash
# Run coverage report
test/run_envoy_bazel_coverage.sh

# Fuzz coverage
FUZZ_COVERAGE=true VALIDATE_COVERAGE=false test/run_envoy_bazel_coverage.sh
```

## Architecture Overview

### Directory Structure

- `source/common/`: Core Envoy code shared by all components (buffer, HTTP, network, event loop, etc.)
- `source/server/`: Standalone server implementation (configuration, workers, main server logic)
- `source/exe/`: Production binary build code
- `source/extensions/`: All extensions (filters, clusters, tracers, etc.)
- `test/`: All test code mirroring source structure
- `test/integration/`: End-to-end integration tests
- `test/mocks/`: Mock implementations of core interfaces
- `api/`: Envoy data plane API (protobuf definitions)
- `envoy/`: Public interface headers (mostly abstract classes)

### Extensions Layout

Extensions are organized by type under `source/extensions/`:
- `access_loggers/`: Access log implementations
- `filters/http/`: HTTP L7 filters
- `filters/network/`: L4 network filters
- `filters/listener/`: Listener filters
- `clusters/`: Cluster implementations
- `transport_sockets/`: Transport socket implementations (TLS, etc.)
- `tracers/`: Distributed tracing implementations
- `stat_sinks/`: Statistics sink implementations
- `health_checker/`: Health checker implementations

Each extension uses its own namespace (e.g., `Envoy::Extensions::NetworkFilters::Echo`).

### Key Architecture Components

**Threading Model**: Envoy uses a thread-per-core model with a main thread and worker threads. Most processing happens on worker threads without locks.

**Event Loop**: Based on libevent, all I/O is non-blocking and event-driven.

**Connection Management**: Connections are owned by worker threads. HTTP/1.1, HTTP/2, and HTTP/3 are all supported.

**Filter Chain**: Both L4 (network) and L7 (HTTP) filter chains are supported for request/response processing.

**Upstream Management**: Cluster management, load balancing, health checking, and connection pooling.

**Configuration**: Dynamic configuration via xDS APIs (ADS, CDS, EDS, LDS, RDS, SDS).

## Development Workflow

### Before Starting

1. Install git hooks: `./support/bootstrap`
2. Ensure you have required dependencies (see DEVELOPER.md for platform-specific instructions)
3. Install buildifier: `go install github.com/bazelbuild/buildtools/buildifier@latest`
4. Install buildozer: `go install github.com/bazelbuild/buildtools/buildozer@latest`

### Making Changes

1. Create a branch from main
2. Make changes following STYLE.md coding conventions
3. Add tests with 100% coverage for new code
4. Update documentation if changing user-facing behavior
5. Update changelogs/current.yaml for user-visible changes
6. Run format checks and fix any issues
7. Ensure all tests pass

### Coding Style (Key Points)

- 100 column line limit
- camelCase for functions (starting lowercase): `doFoo()`
- Member variables end with underscore: `int foo_;`
- PascalCase for enum values: `RoundRobin`
- Use `#pragma once` for header guards
- Prefer references over pointers when not null
- Use explicitly sized integer types (`uint64_t` not `size_t`)
- Smart pointers are type aliased: `using FooPtr = std::unique_ptr<Foo>;`
- Use `&&` for move semantics to make intent clear at callsite
- Prefer `unique_ptr` over `shared_ptr`
- All code in top-level `Envoy` namespace
- Use thread annotations (`ABSL_GUARDED_BY`) for shared state
- Braces required for all control statements
- Use anonymous namespaces for file-local functions

### Testing

- Use Google Test framework with Google Mock
- Tests default to StrictMock
- Use `Event::SimulatedTimeSystem` for new tests (not real time)
- Integration tests are in `test/integration/`
- Unit tests mirror source structure
- Mocks are in `test/mocks/`

### Pull Requests

- Title format: `subsystem: description` (e.g., `http conn man: add new feature`)
- 100% test coverage required
- All tests must pass
- Update documentation and release notes for user-visible changes
- Do not rebase once review has started
- DCO sign-off required on all commits

### Runtime Guarding

High-risk changes should be runtime guarded:
```cpp
if (Runtime::runtimeFeatureEnabled("envoy.reloadable_features.my_feature_name")) {
  [new code path]
} else {
  [old code path]
}
```

Register in `source/common/runtime/runtime_features.cc`.

## Extension Development

### Adding a New Extension

1. Add API configuration proto in `api/envoy/extensions/area/plugin/`
2. Implement extension code in `source/extensions/area/plugin/`
3. Create `envoy_cc_extension` with configuration
4. Register in `source/extensions/extensions_build_config.bzl` (or `all_extensions.bzl` if non-removable)
5. Add tests in `test/extensions/area/plugin/`
6. Update CODEOWNERS

### Contrib Extensions

Contrib extensions (experimental or vendor-specific) go in `contrib/` directory:
- API in `api/contrib/envoy/` but use standard namespaces
- Code in `contrib/extensions/`
- Register in `contrib/contrib_build_config.bzl`
- Add metadata to `contrib/extensions_metadata.yaml`

## Debugging

### Stack Traces

Use `tools/stack_decode.py` to resolve stack traces with file/line info:
```bash
bazel test -c dbg //test/server:backtrace_test --cache_test_results=no --test_output=streamed |& tools/stack_decode.py -s bazel-bin/test/server/backtrace_test
```

### Performance Profiling

See `bazel/PPROF.md` for tcmalloc/pprof usage.

## Important Files

- `.bazelrc`: Bazel build configurations
- `CODEOWNERS`: Code ownership for PR review routing
- `CONTRIBUTING.md`: Detailed contribution guidelines
- `STYLE.md`: C++ coding style guide
- `DEVELOPER.md`: Developer documentation index
- `REPO_LAYOUT.md`: Repository organization details
- `bazel/README.md`: Bazel build system guide
- `test/README.md`: Testing framework overview

## CI/CD

- Azure Pipelines is the primary CI system
- Format checks, compilation, and tests run automatically on PRs
- Use `/retest` comment to retry failed CI tasks
- Coverage reports available in Circle CI artifacts tab
