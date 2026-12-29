// Copyright 2026 Confluent Inc.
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

//! Translated from `org.apache.kafka.common.security.authenticator.DefaultLogin`.

use std::sync::Arc;

use crate::common::Error;
use crate::common::config::SaslConfigs;
use crate::common::security::JaasConfig;
use crate::common::security::auth::{AuthenticateCallbackHandler, Login};
use crate::common::security::jdk::{LoginContext, Subject};

use super::AbstractLogin;

/// The login of the mechanisms without a login of their own, such as PLAIN and
/// SCRAM: the login modules run once, when the login is created.
#[doc(alias = "org.apache.kafka.common.security.authenticator.DefaultLogin")]
#[derive(Debug, Default)]
pub(crate) struct DefaultLogin {
    base: AbstractLogin,
}

impl Login for DefaultLogin {
    fn configure(
        &mut self,
        configs: &SaslConfigs,
        context_name: &str,
        jaas_configuration: &JaasConfig,
        login_callback_handler: Arc<dyn AuthenticateCallbackHandler>,
    ) {
        self.base
            .configure(configs, context_name, jaas_configuration, login_callback_handler);
    }

    fn login(&mut self) -> Result<&LoginContext, Error> {
        self.base.login()
    }

    fn subject(&self) -> Subject {
        self.base.subject()
    }

    #[doc(alias = "org.apache.kafka.common.security.authenticator.DefaultLogin#serviceName")]
    fn service_name(&self) -> &str {
        "kafka"
    }

    #[doc(alias = "org.apache.kafka.common.security.authenticator.DefaultLogin#close")]
    fn close(&mut self) {}
}
