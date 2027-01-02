//! Redis Pub/Sub listener re-exports and PyO3 wrappers delegating to `vertebra_resp::define_redis_listener!`.

pub use vertebra_resp::pubsub::{
    CommandDrivenListener, PendingDeliveryGuard, PubSubMessageTuple, RespListenerCore,
    RespPubSubMessage,
};

#[cfg(feature = "pyo3")]
vertebra_resp::define_redis_listener! {
    /// Synchronous Redis Pub/Sub listener (`SyncRedisClient.listener()`).
    SyncRedisListener,
    module = "vertebra.db.adapters.redis._native",
    async_mode = false,
    {}
}

#[cfg(feature = "pyo3")]
vertebra_resp::define_redis_listener! {
    /// Asynchronous command-driven Redis Pub/Sub listener (`AsyncRedisClient.listener()`).
    AsyncRedisListener,
    module = "vertebra.db.adapters.redis._native",
    async_mode = true,
    {
        pub fn submit_subscribe(&self, channels: Vec<String>) -> usize {
            self.inner.submit_subscribe(channels)
        }

        pub fn submit_psubscribe(&self, patterns: Vec<String>) -> usize {
            self.inner.submit_psubscribe(patterns)
        }

        pub fn submit_ssubscribe(&self, shard_channels: Vec<String>) -> usize {
            self.inner.submit_ssubscribe(shard_channels)
        }

        #[pyo3(signature = (channels = Vec::new()))]
        pub fn submit_unsubscribe(&self, channels: Vec<String>) -> usize {
            self.inner.submit_unsubscribe(channels)
        }

        #[pyo3(signature = (patterns = Vec::new()))]
        pub fn submit_punsubscribe(&self, patterns: Vec<String>) -> usize {
            self.inner.submit_punsubscribe(patterns)
        }

        #[pyo3(signature = (shard_channels = Vec::new()))]
        pub fn submit_sunsubscribe(&self, shard_channels: Vec<String>) -> usize {
            self.inner.submit_sunsubscribe(shard_channels)
        }

        pub fn drain_completions(&self) -> Vec<(usize, bool, Option<String>)> {
            self.inner.drain_completions()
        }

        pub fn cancel_operation(&self, op_id: usize) -> bool {
            self.inner.cancel_operation(op_id)
        }

        pub fn notifier_fd(&self) -> i32 {
            self.inner.notifier_fd()
        }
    }
}
