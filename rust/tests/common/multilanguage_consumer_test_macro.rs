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

//! The `multilanguage_consumer_test!` declarative macro — the consumer twin of
//! [`crate::multilanguage_test`].
//!
//! Each invocation expands to seven `#[tokio::test(flavor = "multi_thread")]`
//! wrappers (`name__rust`, `name__grpc_python`, `name__grpc_python_async`,
//! `name__grpc_c`, `name__grpc_dotnet`, `name__grpc_dotnet_async`,
//! `name__grpc_js`) calling the same generic body
//! `async fn body<F: ConsumerBackendFactory>(ctx: &mut TestContext, factory: &F)`.
//! Multi-thread flavor is required: the gRPC consumer's sync trait methods
//! (`assignment`, `subscription`, `paused`, `wakeup`) use `block_in_place`.
//!
//! Consumer test bodies typically produce setup records with a *native* Rust
//! producer (the producer is incidental fixture) and exercise the consumer
//! under test through `factory`.
//!
//! `__grpc_js` drives the Node.js consumer through
//! `javascript/grpc-server/grpc_consumer.js`. As in `multilanguage_test!`, its
//! arm is the JavaScript-only macro [`crate::multilanguage_consumer_js_test`],
//! which the main macro expands to last.
//!
//! The six container-backed arms are individually `#[cfg(feature =
//! "multilanguage-tests")]` and the macro itself is available with only
//! `integration-tests`, the shape [`crate::multilanguage_admin_test`] has.
//! Under `integration-tests` alone (`make test-integration`, `verify-commit`)
//! an invocation expands to the `__rust` arm only, which drives the production
//! `Consumer` trait against the same broker, so converting a Rust-only consumer
//! integration test into a scenario costs no coverage at any feature level. The
//! helpers such a scenario needs at that level live in
//! [`crate::common::consumer_scenario`].
//!
//! Every arm prints one timing line to stderr when it ends, through
//! [`crate::common::arm_timer::ArmTimer`], which shows in CI logs for passing
//! tests too.

/// Expand a generic consumer test body into seven `#[tokio::test]` wrappers, one
/// per backend (rust / grpc_python / grpc_python_async / grpc_c / grpc_dotnet /
/// grpc_dotnet_async / grpc_js). Two forms, mirroring `multilanguage_test!`: with
/// or without an explicit `ClusterConfig`.
///
/// Leading outer attributes (`#[ignore = "<reason>"]`) are applied to every
/// arm: the form for a scenario that exposes a defect in the shared Rust core,
/// which every backend reaches.
#[macro_export]
macro_rules! multilanguage_consumer_test {
    ($(#[$attr:meta])* $name:ident, $body:ident) => {
        $crate::multilanguage_consumer_test!(
            $(#[$attr])* $name,
            $body,
            $crate::common::cluster_config::ClusterConfig::default()
        );
    };
    ($(#[$attr:meta])* $name:ident, $body:ident, $cluster_config:expr) => {
        ::pastey::paste! {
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
        $crate::multilanguage_consumer_js_test!($(#[$attr])* $name, $body, $cluster_config);
    };
}

/// The `__grpc_js` arm of [`crate::multilanguage_consumer_test`] alone: one
/// `#[tokio::test]` wrapper that runs `$body` on the JavaScript backend, named
/// `<name>__grpc_js`. `multilanguage_consumer_test!` expands to it for its own
/// `__grpc_js` arm, as `multilanguage_test!` does to
/// [`crate::multilanguage_js_test`]; a scenario that runs on the JavaScript
/// backend only invokes it directly, with the same forms and attributes.
#[macro_export]
macro_rules! multilanguage_consumer_js_test {
    ($(#[$attr:meta])* $name:ident, $body:ident) => {
        $crate::multilanguage_consumer_js_test!(
            $(#[$attr])* $name,
            $body,
            $crate::common::cluster_config::ClusterConfig::default()
        );
    };
    ($(#[$attr:meta])* $name:ident, $body:ident, $cluster_config:expr) => {
        ::pastey::paste! {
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
