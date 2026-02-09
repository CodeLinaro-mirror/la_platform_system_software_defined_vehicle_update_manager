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

use binder::{DeathRecipient, FromIBinder, IBinder, StatusCode, Strong};
use log::{debug, info, warn};
use sdv_status_rs::{SdvResult, SdvStatus, SdvStatusCode};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

type BoxedFuture<T> = Pin<Box<dyn Future<Output = T> + Send + Sync>>;
type BinderFetcherResult<T> = Result<Strong<T>, StatusCode>;

// Type alias for the reconnect listener callback.
// Needed by mockall to enable automock for the set_reconnect_listener fn.
type ReconnectListener<T> = Box<dyn Fn(&Strong<T>) + Send + Sync>;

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
    pub fn get_binder(self: &Arc<Self>) -> &Arc<Mutex<Option<Strong<T>>>> {
        &self.binder
    }

    /// Set callback for async binder reconnection.
    pub async fn set_reconnect_listener(self: &Arc<Self>, listener: ReconnectListener<T>) {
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
        listener.as_ref().inspect(|listener| listener(&binder));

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
