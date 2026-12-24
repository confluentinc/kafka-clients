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

//! Translated from `org.apache.kafka.common.security.authenticator.LoginManager`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use log::trace;

use crate::common::Error;
use crate::common::config::SaslConfigs;
use crate::common::config::config_def::ParsedValue;
use crate::common::config::types::Password;
use crate::common::security::JaasContext;
use crate::common::security::auth::{AuthenticateCallbackHandler, Login};
use crate::common::security::jdk::Subject;

use super::DefaultLogin;
use super::abstract_login::DefaultLoginCallbackHandler;

/// A `Login` implementation, Java's `Class<? extends Login>`.
///
/// Not a Java class (DoD #7): Java keys a login on the class objects and
/// creates instances by reflection (`Utils.newInstance`). Rust has neither, so
/// the classes a login can be are a closed enum, with a test kind for the
/// tests of the cache.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum LoginClass {
    /// `DefaultLogin`.
    DefaultLogin,
    /// A login the tests define.
    #[cfg(test)]
    Test(tests::TestKind),
}

impl LoginClass {
    /// Java's `Utils.newInstance(loginClass)`.
    fn new_instance(&self) -> Box<dyn Login> {
        match self {
            LoginClass::DefaultLogin => Box::new(DefaultLogin::default()),
            #[cfg(test)]
            LoginClass::Test(kind) => kind.new_login(),
        }
    }
}

/// An `AuthenticateCallbackHandler` implementation for a login, Java's
/// `Class<? extends AuthenticateCallbackHandler>`; see [`LoginClass`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum LoginCallbackHandlerClass {
    /// `AbstractLogin.DefaultLoginCallbackHandler`.
    DefaultLoginCallbackHandler,
    /// A handler the tests define.
    #[cfg(test)]
    Test(tests::TestKind),
}

impl LoginCallbackHandlerClass {
    /// Java's `Utils.newInstance(loginCallbackClass)`.
    fn new_instance(&self) -> Box<dyn AuthenticateCallbackHandler> {
        match self {
            LoginCallbackHandlerClass::DefaultLoginCallbackHandler => Box::new(DefaultLoginCallbackHandler),
            #[cfg(test)]
            LoginCallbackHandlerClass::Test(kind) => kind.new_handler(),
        }
    }
}

/// The logins of dynamic JAAS configurations (`sasl.jaas.config`), shared by
/// the clients of the process: Java's `DYNAMIC_INSTANCES`, whose lock is
/// Java's `synchronized (LoginManager.class)`. Java's `STATIC_INSTANCES` holds
/// the logins of the JVM's static JAAS configuration, which this client does
/// not read, so it has no counterpart.
static DYNAMIC_INSTANCES: LazyLock<Mutex<HashMap<LoginMetadata, Arc<LoginManager>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn instances() -> MutexGuard<'static, HashMap<LoginMetadata, Arc<LoginManager>>> {
    DYNAMIC_INSTANCES.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A login shared by every channel builder with the same JAAS configuration,
/// login classes and `sasl.*` settings, reference counted and closed when the
/// last one releases it.
#[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager")]
pub(crate) struct LoginManager {
    login: Mutex<Box<dyn Login>>,
    login_metadata: LoginMetadata,
    login_callback_handler: Arc<dyn AuthenticateCallbackHandler>,
    /// Changed only under the lock of `DYNAMIC_INSTANCES`, as Java's `refCount`
    /// is under `LoginManager.class`.
    ref_count: AtomicUsize,
}

impl LoginManager {
    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#LoginManager")]
    fn new(
        jaas_context: &JaasContext,
        sasl_mechanism: &str,
        configs: &SaslConfigs,
        login_metadata: LoginMetadata,
    ) -> Result<Self, Error> {
        let mut login = login_metadata.login_class.new_instance();
        let mut login_callback_handler = login_metadata.login_callback_class.new_instance();
        login_callback_handler.configure(configs, sasl_mechanism, jaas_context.configuration_entries());
        let login_callback_handler: Arc<dyn AuthenticateCallbackHandler> = Arc::from(login_callback_handler);
        login.configure(
            configs,
            jaas_context.name(),
            jaas_context.configuration(),
            Arc::clone(&login_callback_handler),
        );
        if let Err(error) = login.login() {
            Self::close_resources(login.as_mut(), login_callback_handler.as_ref());
            return Err(error);
        }
        Ok(Self {
            login: Mutex::new(login),
            login_metadata,
            login_callback_handler,
            ref_count: AtomicUsize::new(0),
        })
    }

    /// Returns an instance of `LoginManager` and increases its reference count.
    ///
    /// `release` should be invoked when the `LoginManager` is no longer needed.
    /// This method will try to reuse an existing `LoginManager` for the
    /// provided context type: login managers are reused for the same dynamic
    /// config value, login classes and `sasl.*` settings.
    ///
    /// # Arguments
    ///
    /// - `jaas_context` - JAAS context, loaded from `sasl.jaas.config`
    /// - `sasl_mechanism` - SASL mechanism for which login manager is being
    ///   acquired. The single login module in `jaas_context` corresponds to
    ///   this SASL mechanism. Hence the login class is chosen based on this
    ///   mechanism.
    /// - `default_login_class` - Default login class to use if an override is
    ///   not specified in `configs`
    /// - `configs` - Config options used to configure the login if a new login
    ///   manager is created.
    ///
    /// # Errors
    ///
    /// The login failed: the JDK's `LoginException`, an `Error::is_kafka_error`
    /// error.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#acquireLoginManager")]
    pub(crate) fn acquire_login_manager(
        jaas_context: &JaasContext,
        sasl_mechanism: &str,
        default_login_class: LoginClass,
        configs: &SaslConfigs,
    ) -> Result<Arc<LoginManager>, Error> {
        let login_class = Self::configured_class_or_default(default_login_class);
        // OAUTHBEARER's default login callback handler,
        // `OAuthBearerUnsecuredLoginCallbackHandler`, comes with its mechanism.
        let login_callback_class =
            Self::configured_class_or_default(LoginCallbackHandlerClass::DefaultLoginCallbackHandler);
        let mut instances = instances();
        let Some(jaas_config_value) = jaas_context.dynamic_jaas_config() else {
            // Java caches a login of the static JAAS configuration under the
            // context's name. This client reads no static configuration:
            // `JaasContext::load_client_context` fails without
            // `sasl.jaas.config`, so a context here is always dynamic.
            return Err(Error::local_illegal_state(format!(
                "No dynamic JAAS configuration in the context {}",
                jaas_context.name()
            )));
        };
        let login_metadata = LoginMetadata::new(jaas_config_value.clone(), login_class, login_callback_class, configs);
        let login_manager = match instances.get(&login_metadata) {
            Some(login_manager) => Arc::clone(login_manager),
            None => {
                let login_manager = Arc::new(LoginManager::new(
                    jaas_context,
                    sasl_mechanism,
                    configs,
                    login_metadata.clone(),
                )?);
                instances.insert(login_metadata, Arc::clone(&login_manager));
                login_manager
            },
        };
        // Java's `SecurityUtils.addConfiguredSecurityProviders` installs the
        // providers `security.providers` names, which names classes: no
        // counterpart here.
        login_manager.acquire();
        Ok(login_manager)
    }

    /// The subject of the login, shared with every channel that uses it.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#subject")]
    pub(crate) fn subject(&self) -> Subject {
        self.login().subject()
    }

    /// The service name of the login.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#serviceName")]
    pub(crate) fn service_name(&self) -> String {
        self.login().service_name().to_owned()
    }

    /// The JAAS configuration the login is cached under. Only for testing.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#cacheKey")]
    #[cfg_attr(not(test), expect(dead_code, reason = "only for testing, as in Java"))]
    pub(crate) fn cache_key(&self) -> &Password {
        &self.login_metadata.config_info
    }

    fn login(&self) -> MutexGuard<'_, Box<dyn Login>> {
        self.login.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#acquire")]
    fn acquire(&self) {
        self.ref_count.fetch_add(1, Ordering::Relaxed);
        trace!("{self} acquired");
    }

    /// Decrease the reference count for this instance and release resources if
    /// it reaches 0.
    ///
    /// # Errors
    ///
    /// `Error::is_local_illegal_state_error` if every reference was already
    /// released.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#release")]
    pub(crate) fn release(&self) -> Result<(), Error> {
        let mut instances = instances();
        let ref_count = self.ref_count.load(Ordering::Relaxed);
        if ref_count == 0 {
            return Err(Error::local_illegal_state(format!("release() called on disposed {self}")));
        } else if ref_count == 1 {
            instances.remove(&self.login_metadata);
            self.login().close();
            self.login_callback_handler.close();
        }
        self.ref_count.store(ref_count - 1, Ordering::Relaxed);
        trace!("{self} released");
        Ok(())
    }

    /// Closes the login and the callback handler. Java logs a failure to close
    /// either; neither can fail here.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#closeResources")]
    fn close_resources(login: &mut dyn Login, login_callback_handler: &dyn AuthenticateCallbackHandler) {
        login.close();
        login_callback_handler.close();
    }

    /// Java returns the class a `sasl.login.class`,
    /// `sasl.login.callback.handler.class` (or, on a broker, its
    /// listener-prefixed form) configures, else the default. A configuration
    /// never takes a class here (CLAUDE.md §2), so it is always the default.
    #[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager#configuredClassOrDefault")]
    fn configured_class_or_default<T>(default_class: T) -> T {
        default_class
    }
}

impl fmt::Display for LoginManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let login = self.login();
        // Java prints the subject's public credential set, whose `toString()`
        // is the JDK's default (the set's class and hash code), never its
        // content; the number of public credentials stands in for it, so no
        // credential is printed.
        write!(
            f,
            "LoginManager(serviceName={}, publicCredentials={}, refCount={})",
            login.service_name(),
            login.subject().public_credentials_count(),
            self.ref_count.load(Ordering::Relaxed)
        )
    }
}

impl fmt::Debug for LoginManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let login = self.login();
        f.debug_struct("LoginManager")
            .field("service_name", &login.service_name())
            .field("subject", &login.subject())
            .field("login_metadata", &self.login_metadata)
            .field("ref_count", &self.ref_count.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// The key of a cached login: the JAAS configuration, the login classes and
/// every `sasl.*` setting.
///
/// # Translation notes
///
/// Java's generic `LoginMetadata<T>` is keyed on a `Password` for a dynamic
/// configuration and on the context name for a static one; only the dynamic
/// form exists here. A `Password` compares by its value and a `Double` by its
/// bits, as Java's `equals` does. Its `Debug` prints the `sasl.*` keys, not
/// their values.
#[doc(alias = "org.apache.kafka.common.security.authenticator.LoginManager$LoginMetadata")]
#[derive(Clone, PartialEq, Eq, Hash)]
struct LoginMetadata {
    config_info: Password,
    login_class: LoginClass,
    login_callback_class: LoginCallbackHandlerClass,
    sasl_configs: BTreeMap<String, Option<ParsedValue>>,
}

impl LoginMetadata {
    fn new(
        config_info: Password,
        login_class: LoginClass,
        login_callback_class: LoginCallbackHandlerClass,
        configs: &SaslConfigs,
    ) -> Self {
        let sasl_configs = configs
            .configs
            .iter()
            .filter(|(key, _)| key.starts_with("sasl."))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        Self { config_info, login_class, login_callback_class, sasl_configs }
    }
}

impl fmt::Debug for LoginMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoginMetadata")
            .field("config_info", &self.config_info)
            .field("login_class", &self.login_class)
            .field("login_callback_class", &self.login_callback_class)
            .field("sasl_configs", &self.sasl_configs.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// Translated from
/// `org.apache.kafka.common.security.authenticator.LoginManagerTest`.
///
/// Skipped: `testServerLoginManager`, which loads a broker's contexts; and the
/// static halves of `testClientLoginManager` and
/// `testLoginManagerWithDifferentConfigs`, which load the JVM's static JAAS
/// configuration, which this client does not read. Java's `tearDown` empties
/// the cache with `closeAll`; `cargo test` runs these tests in parallel with
/// every other test of the crate that builds a SASL client, in one process, so
/// each test uses a JAAS string of its own and nothing empties the cache
/// (`closeAll`, only for tests in Java, is not translated).
#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::AtomicU64;

    use super::*;
    use crate::common::Error;
    use crate::common::security::JaasConfig;
    use crate::common::security::jdk::{AppConfigurationEntry, Callback, CallbackHandler, LoginContext};

    /// A login or handler class of the tests: it records each `close`, and
    /// its login fails.
    #[derive(Clone, Debug)]
    pub(crate) struct TestKind {
        id: u64,
        login_closes: Arc<AtomicUsize>,
        handler_closes: Arc<AtomicUsize>,
    }

    impl PartialEq for TestKind {
        fn eq(&self, other: &Self) -> bool {
            self.id == other.id
        }
    }

    impl Eq for TestKind {}

    impl std::hash::Hash for TestKind {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.id.hash(state);
        }
    }

    impl TestKind {
        fn new() -> Self {
            static NEXT_ID: AtomicU64 = AtomicU64::new(0);
            Self {
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                login_closes: Arc::new(AtomicUsize::new(0)),
                handler_closes: Arc::new(AtomicUsize::new(0)),
            }
        }

        pub(super) fn new_login(&self) -> Box<dyn Login> {
            Box::new(TestLogin { kind: self.clone(), subject: Subject::default() })
        }

        pub(super) fn new_handler(&self) -> Box<dyn AuthenticateCallbackHandler> {
            Box::new(TestHandler { kind: self.clone() })
        }
    }

    struct TestLogin {
        kind: TestKind,
        subject: Subject,
    }

    impl Login for TestLogin {
        fn configure(
            &mut self,
            _configs: &SaslConfigs,
            _context_name: &str,
            _jaas_configuration: &JaasConfig,
            _login_callback_handler: Arc<dyn AuthenticateCallbackHandler>,
        ) {
        }

        fn login(&mut self) -> Result<&LoginContext, Error> {
            Err(Error::kafka_message("Expecting a login error"))
        }

        fn subject(&self) -> Subject {
            self.subject.clone()
        }

        fn service_name(&self) -> &str {
            "test"
        }

        fn close(&mut self) {
            self.kind.login_closes.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct TestHandler {
        kind: TestKind,
    }

    impl CallbackHandler for TestHandler {
        fn handle(&self, _callbacks: &mut [Callback], _subject: Option<&Subject>) -> Result<(), Error> {
            Ok(())
        }
    }

    impl AuthenticateCallbackHandler for TestHandler {
        fn configure(&mut self, _: &SaslConfigs, _: &str, _: &[AppConfigurationEntry]) {}

        fn close(&self) {
            self.kind.handler_closes.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A dynamic PLAIN context of its own for each test: the cache is shared
    /// by every test in the process.
    fn dynamic_plain_context(user: &str) -> Password {
        Password::new(format!(
            "org.apache.kafka.common.security.plain.PlainLoginModule required user=\"{user}\" \
             password=\"plain-made-up\";"
        ))
    }

    fn configs(jaas: &Password, extra: &[(&str, ParsedValue)]) -> SaslConfigs {
        let mut configs = BTreeMap::from([(
            SaslConfigs::SASL_JAAS_CONFIG.to_owned(),
            Some(ParsedValue::Password(jaas.clone())),
        )]);
        for (key, value) in extra {
            configs.insert(key.to_string(), Some(value.clone()));
        }
        SaslConfigs { jaas_config: Some(jaas.clone()), configs, ..SaslConfigs::default() }
    }

    fn acquire(context: &JaasContext, configs: &SaslConfigs) -> Arc<LoginManager> {
        LoginManager::acquire_login_manager(context, "PLAIN", LoginClass::DefaultLogin, configs).unwrap()
    }

    #[test]
    fn test_client_login_manager() {
        let dynamic_plain_context = dynamic_plain_context("lmt-client-user");
        let configs = configs(&dynamic_plain_context, &[]);
        let dynamic_context = JaasContext::load_client_context(&configs).unwrap();

        let dynamic_login = acquire(&dynamic_context, &configs);
        assert_eq!(&dynamic_plain_context, dynamic_login.cache_key());
        assert!(Arc::ptr_eq(&dynamic_login, &acquire(&dynamic_context, &configs)));

        verify_login_manager_release(&dynamic_login, 2, &dynamic_context, &configs);
    }

    #[test]
    fn test_login_manager_with_different_configs() {
        let dynamic_plain_context = dynamic_plain_context("lmt-different-user");
        let configs1 = configs(
            &dynamic_plain_context,
            &[(
                "sasl.oauthbearer.token.endpoint.url",
                ParsedValue::String("http://host1:1234".to_owned()),
            )],
        );
        let configs2 = configs(
            &dynamic_plain_context,
            &[(
                "sasl.oauthbearer.token.endpoint.url",
                ParsedValue::String("http://host2:1234".to_owned()),
            )],
        );
        let dynamic_context = JaasContext::load_client_context(&configs1).unwrap();
        // `client.id` is not a `sasl.*` key, so it does not take part in the
        // key: the Rust `SaslConfigs` holds only `sasl.*` keys, and a key from
        // elsewhere is filtered out as Java filters it.
        let mut configs3 = configs(&dynamic_plain_context, &[]);
        configs3.configs = configs1.configs.clone();
        configs3
            .configs
            .insert("client.id".to_owned(), Some(ParsedValue::String("client3".to_owned())));

        let dynamic_login1 = acquire(&dynamic_context, &configs1);
        let dynamic_login2 = acquire(&dynamic_context, &configs2);

        assert_eq!(&dynamic_plain_context, dynamic_login1.cache_key());
        assert_eq!(&dynamic_plain_context, dynamic_login2.cache_key());
        assert!(!Arc::ptr_eq(&dynamic_login1, &dynamic_login2));

        assert!(Arc::ptr_eq(&dynamic_login1, &acquire(&dynamic_context, &configs1)));
        assert!(Arc::ptr_eq(&dynamic_login2, &acquire(&dynamic_context, &configs2)));
        let copy1 = SaslConfigs { configs: configs1.configs.clone(), ..configs(&dynamic_plain_context, &[]) };
        assert!(Arc::ptr_eq(&dynamic_login1, &acquire(&dynamic_context, &copy1)));
        assert!(Arc::ptr_eq(&dynamic_login1, &acquire(&dynamic_context, &configs3)));

        verify_login_manager_release(&dynamic_login1, 4, &dynamic_context, &configs1);
        verify_login_manager_release(&dynamic_login2, 2, &dynamic_context, &configs2);
    }

    /// A `Password` compares by its value, a `Double` by its bits.
    #[test]
    fn test_cache_key_compares_values() {
        let jaas = dynamic_plain_context("lmt-values-user");
        let secret = |value: &str| {
            (
                "sasl.oauthbearer.client.credentials.client.secret",
                ParsedValue::Password(Password::new(value)),
            )
        };
        let factor = |value: f64| ("sasl.login.refresh.window.factor", ParsedValue::Double(value));
        let context = JaasContext::load_client_context(&configs(&jaas, &[])).unwrap();
        let first = acquire(&context, &configs(&jaas, &[secret("a"), factor(0.8)]));
        assert!(Arc::ptr_eq(
            &first,
            &acquire(&context, &configs(&jaas, &[secret("a"), factor(0.8)]))
        ));
        let other_secret = acquire(&context, &configs(&jaas, &[secret("b"), factor(0.8)]));
        assert!(!Arc::ptr_eq(&first, &other_secret));
        let negative_zero = acquire(&context, &configs(&jaas, &[secret("a"), factor(-0.0)]));
        let zero = acquire(&context, &configs(&jaas, &[secret("a"), factor(0.0)]));
        assert!(!Arc::ptr_eq(&negative_zero, &zero), "0.0 and -0.0 differ by their bits");
        for login in [&first, &first, &other_secret, &negative_zero, &zero] {
            login.release().unwrap();
        }
    }

    #[test]
    fn test_should_rethrow_error_on_error_login_attempt() {
        let jaas = dynamic_plain_context("lmt-rethrow-user");
        let configs = configs(&jaas, &[]);
        let dynamic_context = JaasContext::load_client_context(&configs).unwrap();
        let kind = TestKind::new();
        let login_metadata = LoginMetadata::new(
            jaas.clone(),
            LoginClass::Test(kind.clone()),
            LoginCallbackHandlerClass::Test(kind.clone()),
            &configs,
        );

        let error = LoginManager::new(&dynamic_context, "PLAIN", &configs, login_metadata).unwrap_err();
        assert!(error.is_kafka_error(), "{error:?}");
        assert_eq!(error.message(), "Expecting a login error");

        assert_eq!(kind.login_closes.load(Ordering::Relaxed), 1);
        assert_eq!(kind.handler_closes.load(Ordering::Relaxed), 1);
    }

    /// An unknown login module fails the login with the JDK's message, and
    /// nothing is cached.
    #[test]
    fn test_unknown_login_module() {
        let jaas = Password::new("com.example.LmtMissingModule required;");
        let configs = configs(&jaas, &[]);
        let context = JaasContext::load_client_context(&configs).unwrap();
        let error =
            LoginManager::acquire_login_manager(&context, "PLAIN", LoginClass::DefaultLogin, &configs).unwrap_err();
        assert!(error.is_kafka_error(), "{error:?}");
        assert_eq!(error.message(), "No LoginModule found for com.example.LmtMissingModule");
        assert!(std::error::Error::source(&error).is_none());
        let key = LoginMetadata::new(
            jaas.clone(),
            LoginClass::DefaultLogin,
            LoginCallbackHandlerClass::DefaultLoginCallbackHandler,
            &configs,
        );
        assert!(!instances().contains_key(&key), "a failed login is not cached");
    }

    #[test]
    fn test_release_of_a_disposed_manager_fails() {
        let jaas = dynamic_plain_context("lmt-disposed-user");
        let configs = configs(&jaas, &[]);
        let context = JaasContext::load_client_context(&configs).unwrap();
        let login = acquire(&context, &configs);
        login.release().unwrap();
        let error = login.release().unwrap_err();
        assert!(error.is_local_illegal_state_error(), "{error:?}");
        assert_eq!(
            error.message(),
            "release() called on disposed LoginManager(serviceName=kafka, publicCredentials=0, refCount=0)"
        );
    }

    /// The login prints the number of its public credentials, not the
    /// credentials, and its subject, cache key and metadata no secret.
    #[test]
    fn test_no_secret_is_printed() {
        let jaas = Password::new(
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"lmt-print-user\" \
             password=\"lmt-print-made-up\";",
        );
        let configs = configs(
            &jaas,
            &[("sasl.madeup.unknown", ParsedValue::String("lmt-print-made-up".to_owned()))],
        );
        let context = JaasContext::load_client_context(&configs).unwrap();
        let login = acquire(&context, &configs);
        assert_eq!(
            login.to_string(),
            "LoginManager(serviceName=kafka, publicCredentials=1, refCount=1)"
        );
        let renderings = [
            login.to_string(),
            format!("{login:?}"),
            format!("{login:#?}"),
            format!("{:?}", login.subject()),
            login.cache_key().to_string(),
            format!("{:?}", login.cache_key()),
            format!("{:?}", login.login_metadata),
        ];
        for rendering in renderings {
            assert!(!rendering.contains("lmt-print-made-up"), "a secret was printed");
        }
        login.release().unwrap();
        let double_release = login.release().unwrap_err().message().to_owned();
        for rendering in [login.to_string(), double_release] {
            assert!(!rendering.contains("lmt-print-user"), "a credential was printed: {rendering}");
        }
    }

    fn verify_login_manager_release(
        login_manager: &Arc<LoginManager>,
        acquire_count: usize,
        jaas_context: &JaasContext,
        configs: &SaslConfigs,
    ) {
        // Release all except one reference and verify that the loginManager is still cached
        for _ in 0..acquire_count - 1 {
            login_manager.release().unwrap();
        }
        assert!(Arc::ptr_eq(login_manager, &acquire(jaas_context, configs)));

        // Release all references and verify that new LoginManager is created on next acquire
        for _ in 0..2 {
            login_manager.release().unwrap();
        }
        let new_login_manager = acquire(jaas_context, configs);
        assert!(!Arc::ptr_eq(login_manager, &new_login_manager));
        new_login_manager.release().unwrap();
    }
}
