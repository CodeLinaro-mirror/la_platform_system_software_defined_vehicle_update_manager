/*
 * Copyright (C) 2026 The Android Open Source Project
 *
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
//! Utility for connecting to async binder with reconnect on death notification.

use async_trait::async_trait;
use binder::{DeathRecipient, FromIBinder, IBinder, StatusCode, Strong};
use log::{debug, info, warn};
use sdv_status_rs::{SdvResult, SdvStatus, SdvStatusCode};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

/// Example usage:
/// lock_or_err(self.my_service, my_service, my_service_guard, "MyService is unavailable");
///
/// Lock the mutex returned by PersistentBinderAsync::get_binder(). The mutex guard returned
/// by calling lock() on the mutex remains in scope as $guard.
///
/// If the Option within the mutex guard is Some, write that to $service. If the Option
/// within is None, return an SdvStatus::Err immediately with code SdvStatusCode::Unavailable and
/// message $message.
///
/// Example usage, alternate form:
/// lock_or_err(self, my_service, "MyService is unavailable");
///
/// Same behavior as above, however the locations and names of the resources change.
///
/// The service with member name $name is accessed from $self ($self.$name). The mutex guard
/// is saved as `service_guard` within the scope, so be sure nothing else is named this to
/// avoid name collisions.
#[macro_export]
macro_rules! lock_or_err {
    ($self:ident, $name:ident, $message:expr_2021) => {
        lock_or_err!($self.$name, $name, service_guard, $message);
    };
    ($persistent_binder:expr_2021, $service:ident, $guard:ident, $message:expr_2021) => {
        let $guard = $persistent_binder.get_binder().lock().await;

        let $service = $guard
            .as_ref()
            .ok_or_else(|| SdvStatus::with_message(SdvStatusCode::Unavailable, $message))?;
    };
}

/// Helper type alias for a pinned, boxed future.
type BoxedFuture<T> = Pin<Box<dyn Future<Output = T> + Send + Sync>>;

type BinderFetcherResult<T> = Result<Strong<T>, StatusCode>;

/// Type alias for the reconnect listener callback.
/// Needed by mockall to enable automock for the set_reconnect_listener fn.
pub type ReconnectListener<T> =
    Box<dyn Fn(&Strong<T>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Connection to async binder that reconnects on receiving death notification.
pub struct PersistentBinderAsync<T: FromIBinder + ?Sized> {
    binder: Arc<Mutex<Option<Strong<T>>>>,
    binder_fetcher: Box<dyn Fn() -> BoxedFuture<BinderFetcherResult<T>> + Send + Sync + 'static>,
    death_recipient: Mutex<Option<DeathRecipient>>,
    notify_disconnect: Notify,
    reconnect_listener: Mutex<Option<ReconnectListener<T>>>,
}

impl<T: FromIBinder + ?Sized> PersistentBinderAsync<T> {
    /// Create new persistent async binder connection.
    pub async fn new(
        binder_fetcher: impl Fn() -> BoxedFuture<BinderFetcherResult<T>> + Send + Sync + 'static,
    ) -> SdvResult<Arc<Self>> {
        let persistent_binder_async = Arc::new(PersistentBinderAsync {
            binder: Arc::new(Mutex::new(None)),
            binder_fetcher: Box::new(binder_fetcher),
            death_recipient: Mutex::new(None),
            notify_disconnect: Notify::new(),
            reconnect_listener: Mutex::new(None),
        });

        persistent_binder_async.connect_and_link().await?;

        let persistent_binder_async_clone = persistent_binder_async.clone();
        tokio::task::spawn(async move { persistent_binder_async_clone.reconnect_loop().await });

        Ok(persistent_binder_async)
    }

    /// Returns the active async binder connection.
    pub fn get_binder(&self) -> &Arc<Mutex<Option<Strong<T>>>> {
        &self.binder
    }

    /// Set callback for async binder reconnection.
    pub async fn set_reconnect_listener(&self, listener: ReconnectListener<T>) {
        *self.reconnect_listener.lock().await = Some(listener);
    }

    async fn connect_and_link(self: &Arc<Self>) -> SdvResult<()> {
        let binder = (self.binder_fetcher)().await.map_err(|e| {
            SdvStatus::with_message(
                SdvStatusCode::Unavailable,
                format!("Failed to find interface: {e}"),
            )
        })?;

        let listener = self.reconnect_listener.lock().await;
        if let Some(listener) = listener.as_ref() {
            listener(&binder).await;
        }

        let weak_self = Arc::downgrade(self);
        let callback = move || {
            let Some(strong_self) = weak_self.upgrade() else {
                debug!("Unable to get connection in death watcher callback");
                return;
            };

            strong_self.notify_disconnect.notify_one();
        };

        let mut death_recipient = DeathRecipient::new(callback);
        binder.as_binder().link_to_death(&mut death_recipient).map_err(|e| {
            let err_msg = format!("Failed to link to death for service: {e}.");
            warn!("{}", err_msg);
            SdvStatus::with_message(SdvStatusCode::Internal, err_msg)
        })?;

        *self.death_recipient.lock().await = Some(death_recipient);
        *self.binder.lock().await = Some(binder);
        info!("Successfully connected to service");
        Ok(())
    }

    async fn reconnect_loop(self: &Arc<Self>) {
        loop {
            self.notify_disconnect.notified().await;
            *self.binder.lock().await = None;
            warn!("Connection lost. Starting reconnection attempts...");

            loop {
                if self.connect_and_link().await.is_ok() {
                    info!("Service reconnected successfully.");
                    break;
                }

                // TODO b/491854273 instead of immediately retrying, an exponentional backoff would
                // be better to ensure we don't use too many system resources.
                warn!("Retrying connection...");
            }
        }
    }
}

/// Trait abstraction for managing persistent async binder connections.
/// Allows mocking the connection manager in unit tests.
#[mockall::automock]
#[async_trait]
pub trait BinderConnectionManagerAsync<T: FromIBinder + ?Sized + 'static>: Send + Sync {
    /// Returns a reference-counted mutex containing the active binder connection, if available.
    fn get_binder(&self) -> &Arc<tokio::sync::Mutex<Option<Strong<T>>>>;

    /// Sets a callback to be invoked when the binder connection is re-established.
    async fn set_reconnect_listener(&self, listener: ReconnectListener<T>);
}

#[async_trait]
impl<T: FromIBinder + ?Sized + 'static> BinderConnectionManagerAsync<T>
    for PersistentBinderAsync<T>
{
    fn get_binder(&self) -> &Arc<tokio::sync::Mutex<Option<Strong<T>>>> {
        self.get_binder()
    }

    async fn set_reconnect_listener(&self, listener: ReconnectListener<T>) {
        self.set_reconnect_listener(listener).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockPersistentBinder {
        binder: Arc<Mutex<Option<String>>>,
    }

    impl MockPersistentBinder {
        fn get_binder(&self) -> &Arc<Mutex<Option<String>>> {
            &self.binder
        }
    }

    #[tokio::test]
    async fn test_lock_or_err_success() {
        let binder = Arc::new(Mutex::new(Some("success".to_string())));
        let mock = MockPersistentBinder { binder };

        let result: SdvResult<()> = async {
            lock_or_err!(mock, service, guard, "unavailable");
            assert_eq!(service, "success");
            Ok(())
        }
        .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_lock_or_err_failure() {
        let binder = Arc::new(Mutex::new(None));
        let mock = MockPersistentBinder { binder };

        let result: SdvResult<()> = async {
            lock_or_err!(mock, _service, guard, "unavailable message");
            Ok(())
        }
        .await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.status_code(), SdvStatusCode::Unavailable);
        assert!(err.to_string().contains("unavailable message"));
    }

    struct Wrapper {
        my_service: MockPersistentBinder,
    }

    #[tokio::test]
    async fn test_lock_or_err_short_form() {
        let binder = Arc::new(Mutex::new(Some("success".to_string())));
        let wrapper = Wrapper { my_service: MockPersistentBinder { binder } };

        let result: SdvResult<()> = async {
            lock_or_err!(wrapper, my_service, "unavailable");
            assert_eq!(my_service, "success");
            Ok(())
        }
        .await;

        assert!(result.is_ok());
    }
}
