// Copyright 2025 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The `multilanguage_test!` declarative macro.
//!
//! Each invocation expands to seven `#[tokio::test(flavor = "multi_thread")]`
//! wrappers — one per backend — that call the same generic test body. The
//! body must be `async fn body<F: ProducerBackendFactory>(ctx: &mut TestContext, factory: &F)`.
//!
//! Naming convention: `name__rust`, `name__grpc_python`,
//! `name__grpc_python_async`, `name__grpc_c`, `name__grpc_dotnet`,
//! `name__grpc_dotnet_async`, `name__grpc_js`. The double underscore is
//! intentional so the backend label is easy to grep for in `cargo test` output.
//!
//! `__grpc_js` drives the Node.js producer. The binding has no admin client
//! yet, so this macro and `multilanguage_consumer_test!` have a `__grpc_js` arm
//! and the admin macro has none. [`crate::multilanguage_js_test`] expands to
//! that arm alone, for a scenario that runs on the JavaScript backend only.
//!
//! Every backend that runs in a container behind gRPC shares the `__grpc_`
//! infix, so a single `--skip __grpc` excludes all of them — `make -C
//! rust test-all-features` relies on this. That makes the exclusion
//! **fail-safe**: a new gRPC backend is left out of the Rust-only run by
//! default and is opted in by adding its own target, rather than silently
//! joining a job that has no image for it. `__rust` deliberately lacks the
//! infix — it drives the native client with no container and no gRPC hop.
//!
//! The six container-backed arms are individually `#[cfg(feature =
//! "multilanguage-tests")]` and the macro itself is available with only
//! `integration-tests`, the shape [`crate::multilanguage_admin_test`] has.
//! Under `integration-tests` alone (`make test-integration`, `verify-commit`)
//! an invocation expands to the `__rust` arm only, which drives the production
//! `Producer` trait against the same broker, so converting a Rust-only
//! integration test into a scenario costs no coverage at any feature level.
//!
//! Every arm prints one timing line to stderr when it ends, through
//! [`crate::common::arm_timer::ArmTimer`], which shows in CI logs for passing
//! tests too.
//!
//! Example:
//!
//! ```ignore
//! async fn produce_single_record_inner<F: ProducerBackendFactory>(ctx: &mut TestContext, factory: &F) {
//!     // ... shared assertions ...
//! }
//! multilanguage_test!(test_produce_single_record, produce_single_record_inner);
//! ```

/// Expand a generic test body into seven `#[tokio::test]` wrappers — one
/// per backend (rust / grpc_python / grpc_python_async / grpc_c / grpc_dotnet /
/// grpc_dotnet_async / grpc_js). See module docs for the expected signature of `$body`.
///
/// Two forms are supported:
///   - `multilanguage_test!(name, body)` — uses `ClusterConfig::default()`
///   - `multilanguage_test!(name, body, cfg_expr)` — uses the given
///     `ClusterConfig` expression (e.g. for tests that need a broker
///     with `auto.create.topics.enable=false`).
///
/// Two-arg form delegates to three-arg with the default config; existing
/// callers don't change.
///
/// Leading outer attributes (`#[ignore = "<reason>"]`) are applied to every
/// arm: the form for a scenario that exposes a defect in the shared Rust core,
/// which every backend reaches.
#[macro_export]
macro_rules! multilanguage_test {
    ($(#[$attr:meta])* $name:ident, $body:ident) => {
        $crate::multilanguage_test!(
            $(#[$attr])* $name,
            $body,
            $crate::common::cluster_config::ClusterConfig::default()
        );
    };
    ($(#[$attr:meta])* $name:ident, $body:ident, $cluster_config:expr) => {
        ::paste::paste! {
            // Double underscore is intentional so backend labels are
            // easy to grep in cargo test output, hence non_snake_case.
            $(#[$attr])*
            #[expect(non_snake_case)]
            #[tokio::test(flavor = "multi_thread")]
            async fn [<$name __ rust>]() {
                let mut timer = $crate::common::arm_timer::ArmTimer::start(stringify!($name), "rust");
                let mut ctx = $crate::common::test_context::TestContext::new($cluster_config).await;
                let factory = $crate::common::backend_factory::RustNativeFactory;
                timer.body_started();
                $body(&mut ctx, &factory).await;
            }

            $(#[$attr])*
            #[cfg(feature = "multilanguage-tests")]
            #[expect(non_snake_case)]
            #[tokio::test(flavor = "multi_thread")]
            async fn [<$name __ grpc_python>]() {
                let mut timer = $crate::common::arm_timer::ArmTimer::start(stringify!($name), "grpc_python");
                // Create the TestContext first so the broker network
                // exists before we attempt to attach the python
                // container to it.
                let mut ctx = $crate::common::test_context::TestContext::new($cluster_config).await;
                let handle = $crate::common::backend_pool::get_or_start(
                    $crate::common::backend_pool::BackendKind::Python,
                    ctx.broker_network_name(),
                )
                .await;
                let factory =
                    $crate::common::backend_factory::PythonGrpcFactory::new(handle.channel().await, handle.untimed_channel().await);
                timer.body_started();
                $body(&mut ctx, &factory).await;
            }

            $(#[$attr])*
            #[cfg(feature = "multilanguage-tests")]
            #[expect(non_snake_case)]
            #[tokio::test(flavor = "multi_thread")]
            async fn [<$name __ grpc_python_async>]() {
                let mut timer = $crate::common::arm_timer::ArmTimer::start(stringify!($name), "grpc_python_async");
                let mut ctx = $crate::common::test_context::TestContext::new($cluster_config).await;
                let handle = $crate::common::backend_pool::get_or_start(
                    $crate::common::backend_pool::BackendKind::PythonAsync,
                    ctx.broker_network_name(),
                )
                .await;
                let factory =
                    $crate::common::backend_factory::PythonAsyncGrpcFactory::new(handle.channel().await, handle.untimed_channel().await);
                timer.body_started();
                $body(&mut ctx, &factory).await;
            }

            $(#[$attr])*
            #[cfg(feature = "multilanguage-tests")]
            #[expect(non_snake_case)]
            #[tokio::test(flavor = "multi_thread")]
            async fn [<$name __ grpc_c>]() {
                let mut timer = $crate::common::arm_timer::ArmTimer::start(stringify!($name), "grpc_c");
                let mut ctx = $crate::common::test_context::TestContext::new($cluster_config).await;
                let handle = $crate::common::backend_pool::get_or_start(
                    $crate::common::backend_pool::BackendKind::C,
                    ctx.broker_network_name(),
                )
                .await;
                let factory =
                    $crate::common::backend_factory::CGrpcFactory::new(handle.channel().await, handle.untimed_channel().await);
                timer.body_started();
                $body(&mut ctx, &factory).await;
            }

            $(#[$attr])*
            #[cfg(feature = "multilanguage-tests")]
            #[expect(non_snake_case)]
            #[tokio::test(flavor = "multi_thread")]
            async fn [<$name __ grpc_dotnet>]() {
                let mut timer = $crate::common::arm_timer::ArmTimer::start(stringify!($name), "grpc_dotnet");
                let mut ctx = $crate::common::test_context::TestContext::new($cluster_config).await;
                let handle = $crate::common::backend_pool::get_or_start(
                    $crate::common::backend_pool::BackendKind::Dotnet,
                    ctx.broker_network_name(),
                )
                .await;
                let factory =
                    $crate::common::backend_factory::DotnetGrpcFactory::new(handle.channel().await, handle.untimed_channel().await);
                timer.body_started();
                $body(&mut ctx, &factory).await;
            }

            $(#[$attr])*
            #[cfg(feature = "multilanguage-tests")]
            #[expect(non_snake_case)]
            #[tokio::test(flavor = "multi_thread")]
            async fn [<$name __ grpc_dotnet_async>]() {
                let mut timer = $crate::common::arm_timer::ArmTimer::start(stringify!($name), "grpc_dotnet_async");
                let mut ctx = $crate::common::test_context::TestContext::new($cluster_config).await;
                let handle = $crate::common::backend_pool::get_or_start(
                    $crate::common::backend_pool::BackendKind::DotnetAsync,
                    ctx.broker_network_name(),
                )
                .await;
                let factory =
                    $crate::common::backend_factory::DotnetAsyncGrpcFactory::new(handle.channel().await, handle.untimed_channel().await);
                timer.body_started();
                $body(&mut ctx, &factory).await;
            }
        }
        $crate::multilanguage_js_test!($(#[$attr])* $name, $body, $cluster_config);
    };
}

/// The `__grpc_js` arm of [`crate::multilanguage_test`] alone: one
/// `#[tokio::test]` wrapper that runs `$body` on the JavaScript backend, named
/// `<name>__grpc_js`. `multilanguage_test!` expands to it for its own
/// `__grpc_js` arm; a scenario that runs on the JavaScript backend only
/// invokes it directly, with the same forms and attributes.
#[macro_export]
macro_rules! multilanguage_js_test {
    ($(#[$attr:meta])* $name:ident, $body:ident) => {
        $crate::multilanguage_js_test!(
            $(#[$attr])* $name,
            $body,
            $crate::common::cluster_config::ClusterConfig::default()
        );
    };
    ($(#[$attr:meta])* $name:ident, $body:ident, $cluster_config:expr) => {
        ::paste::paste! {
            $(#[$attr])*
            #[cfg(feature = "multilanguage-tests")]
            #[expect(non_snake_case)]
            #[tokio::test(flavor = "multi_thread")]
            async fn [<$name __ grpc_js>]() {
                let mut timer = $crate::common::arm_timer::ArmTimer::start(stringify!($name), "grpc_js");
                let mut ctx = $crate::common::test_context::TestContext::new($cluster_config).await;
                let handle = $crate::common::backend_pool::get_or_start(
                    $crate::common::backend_pool::BackendKind::Js,
                    ctx.broker_network_name(),
                )
                .await;
                let factory =
                    $crate::common::backend_factory::JsGrpcFactory::new(handle.channel().await, handle.untimed_channel().await);
                timer.body_started();
                $body(&mut ctx, &factory).await;
            }
        }
    };
}
