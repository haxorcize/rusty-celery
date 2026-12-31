//! Redis broker.
#![allow(dead_code)]
use super::{Broker, BrokerBuilder, DeliveryError, DeliveryStream};
use crate::error::{BrokerError, ProtocolError};
use crate::protocol::Delivery;
use crate::protocol::DeliveryInfo;
use crate::protocol::Message;
use crate::protocol::TryDeserializeMessage;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::Stream;
use log::{error, warn};
use redis::aio::ConnectionManager;
use redis::Client;

use std::clone::Clone;
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::{watch, Mutex, OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

#[cfg(test)]
use std::any::Any;

struct Config {
    broker_url: String,
    prefetch_count: u16,
    queues: HashSet<String>,
    heartbeat: Option<u16>,
}

pub struct RedisBrokerBuilder {
    config: Config,
}

#[async_trait]
impl BrokerBuilder for RedisBrokerBuilder {
    /// Create a new `BrokerBuilder`.
    fn new(broker_url: &str) -> Self {
        RedisBrokerBuilder {
            config: Config {
                broker_url: broker_url.into(),
                prefetch_count: 10,
                queues: HashSet::new(),
                heartbeat: Some(60),
            },
        }
    }

    /// Set the prefetch count.
    fn prefetch_count(mut self: Box<Self>, prefetch_count: u16) -> Box<dyn BrokerBuilder> {
        self.config.prefetch_count = prefetch_count;
        self
    }

    /// Declare a queue.
    fn declare_queue(mut self: Box<Self>, name: &str) -> Box<dyn BrokerBuilder> {
        self.config.queues.insert(name.into());
        self
    }

    /// Set the heartbeat.
    fn heartbeat(mut self: Box<Self>, heartbeat: Option<u16>) -> Box<dyn BrokerBuilder> {
        if heartbeat.is_some() {
            warn!("Setting heartbeat on redis broker has no effect on anything");
        }
        self.config.heartbeat = heartbeat;
        self
    }

    /// Construct the `Broker` with the given configuration.
    async fn build(&self, connection_timeout: u32) -> Result<Box<dyn Broker>, BrokerError> {
        let ttl = match std::env::var("CELERY_PROCESSING_TTL_SECONDS") {
            Err(std::env::VarError::NotPresent) => 604800,
            value => value
                .ok()
                .and_then(|v| v.parse::<u32>().ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "CELERY_PROCESSING_TTL_SECONDS must be a positive u32",
                    )
                })?,
        };
        let mut queues: HashSet<String> = HashSet::new();
        for queue_name in &self.config.queues {
            queues.insert(queue_name.into());
        }
        log::info!("Creating client");
        let client = Client::open(&self.config.broker_url[..])
            .map_err(|_| BrokerError::InvalidBrokerUrl(self.config.broker_url.clone()))?;

        // let blocking_conn = client.get_connection().unwrap();

        log::info!("Creating tokio manager");
        let manager = client.get_tokio_connection_manager().await?;

        log::info!("Creating broker");
        Ok(Box::new(RedisBroker {
            ttl,
            uri: self.config.broker_url.clone(),
            queues,
            client,
            manager,
            shutdown: watch::channel(Duration::ZERO).0,
            shutdown_timeout: Duration::from_secs(connection_timeout.into()),
            // Zero means unlimited prefetch.
            slots: (self.config.prefetch_count != 0)
                .then(|| Arc::new(Semaphore::new(self.config.prefetch_count.into()))),
            delivery_info: DeliveryInfo::for_redis_default(),
        }))
    }
}

pub struct RedisBroker {
    uri: String,
    /// Broker connection.
    client: Client,
    manager: ConnectionManager,
    /// Mapping of queue name to Queue struct.
    queues: HashSet<String>,

    shutdown_timeout: Duration,
    shutdown: watch::Sender<Duration>,
    slots: Option<Arc<Semaphore>>,
    ttl: u32,
    delivery_info: DeliveryInfo,
}

#[derive(Clone)]
pub struct Channel {
    connection: ConnectionManager,
    queue_name: String,
    ttl: u32,
    delivery_info: DeliveryInfo,
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Channel {{ {} }}", self.queue_name)
    }
}

// Only limit delivery I/O once cancellation is signalled. A task may run
// longer than the broker timeout, and commands already in flight must keep
// their original future. Repeating an ambiguous write can duplicate work.
async fn delivery_io<T, E: Into<BrokerError>>(
    shutdown: &watch::Receiver<Duration>,
    key: &str,
    operation: &str,
    request: impl Future<Output = Result<T, E>>,
) -> Result<T, BrokerError> {
    let mut signal = shutdown.clone();
    let deadline = async {
        let _ = signal.changed().await;
        let budget = *signal.borrow();
        tokio::time::sleep(budget).await;
    };
    tokio::select! {
        biased;
        result = request => result.map_err(Into::into),
        _ = deadline => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("Redis {operation} timed out during shutdown for {key} (outcome unknown)"),
        ).into()),
    }
}

impl Channel {
    fn new(
        ttl: u32,
        connection: ConnectionManager,
        queue_name: String,
        delivery_info: DeliveryInfo,
    ) -> Self {
        Self {
            ttl,
            connection,
            queue_name,
            delivery_info,
        }
    }

    async fn fetch_task(
        mut self,
        mut shutdown: watch::Receiver<Duration>,
        slots: Option<Arc<Semaphore>>,
    ) -> ConsumerOutput {
        // A retry can reuse both the correlation ID and the delivery tag.
        let key = format!("_celery.{}_processing:{}", self.queue_name, Uuid::new_v4());
        loop {
            // All queues share one budget. Claim capacity before Redis can
            // pop a delivery, and release it before sleeping on an empty queue.
            let permit = if let Some(slots) = &slots {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => return Ok(None),
                    permit = slots.clone().acquire_owned() => {
                        Some(permit.expect("prefetch semaphore never closed"))
                    }
                }
            } else {
                None
            };
            // Give an issued RESERVE time to finish even during shutdown.
            // Store before popping so a failed SET leaves the message queued.
            let raw: Option<String> = delivery_io(
                &shutdown,
                &key,
                "reserve",
                redis::cmd("EVAL")
                    .arg(RESERVE)
                    .arg(2)
                    .arg(&self.queue_name)
                    .arg(&key)
                    .arg(self.ttl)
                    .query_async(&mut self.connection),
            )
            .await?;
            if let Some(raw) = raw {
                let delivery = serde_json::from_str(&raw)?;
                let renewal = tokio::spawn(renew(self.connection.clone(), key.clone(), self.ttl));
                return Ok(Some(Reservation {
                    channel: self,
                    delivery,
                    key,
                    renewal,
                    shutdown,
                    permit: Mutex::new(permit),
                }));
            }
            drop(permit);
            tokio::select! {
                biased;
                _ = shutdown.changed() => return Ok(None),
                _ = tokio::time::sleep(tokio::time::Duration::from_secs(1)) => {}
            }
        }
    }

    async fn send_task(mut self, message: &Message) -> Result<(), BrokerError> {
        Ok(redis::cmd("LPUSH")
            .arg(&self.queue_name)
            .arg(message.json_serialized(Some(self.delivery_info))?)
            .query_async(&mut self.connection)
            .await?)
    }

    async fn resend_task(&self, delivery: &Delivery) -> Result<(), BrokerError> {
        let mut message = delivery.clone().try_deserialize_message()?;
        let retries = message.headers.retries.unwrap_or_default();
        message.headers.retries = Some(retries + 1);
        self.clone().send_task(&message).await?;
        Ok(())
    }
}
const RESERVE: &str = r#"
local message = redis.call('LINDEX', KEYS[1], -1)
if message then
    redis.call('SET', KEYS[2], message, 'EX', ARGV[1])
    redis.call('RPOP', KEYS[1])
end
return message
"#;

struct Reservation {
    channel: Channel,
    delivery: Delivery,
    key: String,
    renewal: tokio::task::JoinHandle<()>,
    shutdown: watch::Receiver<Duration>,
    permit: Mutex<Option<OwnedSemaphorePermit>>,
}

// The consumer logs deliveries at debug level. Never emit the task body or arguments.
impl fmt::Debug for Reservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reservation")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.renewal.abort();
    }
}

async fn renew(mut connection: ConnectionManager, key: String, ttl: u32) {
    loop {
        tokio::time::sleep(tokio::time::Duration::from_secs(ttl.into()) / 3).await;
        // EXPIRE cannot recreate a record concurrently deleted by ack.
        match redis::cmd("EXPIRE")
            .arg(&key)
            .arg(ttl)
            .query_async::<_, bool>(&mut connection)
            .await
        {
            Ok(true) => (),
            Ok(false) => break,
            Err(_) => warn!("Redis processing lease renewal failed"),
        }
    }
}

type ConsumerOutput = Result<Option<Reservation>, BrokerError>;
type ConsumerOutputFuture = Box<dyn Future<Output = ConsumerOutput>>;

pub struct Consumer {
    channel: Channel,
    shutdown: watch::Sender<Duration>,
    error_handler: Box<dyn Fn(BrokerError) + Send + Sync + 'static>,
    polled_pop: Option<std::pin::Pin<ConsumerOutputFuture>>,
    slots: Option<Arc<Semaphore>>,
}

#[async_trait(?Send)]
impl DeliveryStream for Consumer {
    async fn drain_pending(&mut self) -> Result<(), BrokerError> {
        // Never poll the stream here: next() could start another reservation.
        if let Some(fetch) = self.polled_pop.take() {
            if let Some(delivery) = fetch.await? {
                delivery.restore().await?;
            }
        }
        Ok(())
    }
}

impl Reservation {
    async fn restore(&self) -> Result<(), BrokerError> {
        // Preserve the original ETA, retry count and serialized payload.
        // Only delete the lease after LPUSH succeeds, in one Redis operation.
        let restored: bool = delivery_io(
            &self.shutdown,
            &self.key,
            "restore",
            redis::cmd("EVAL")
                .arg(
                    r#"
                local message = redis.call('GET', KEYS[1])
                if not message then return 0 end
                redis.call('LPUSH', KEYS[2], message)
                return redis.call('DEL', KEYS[1])
            "#,
                )
                .arg(2)
                .arg(&self.key)
                .arg(&self.channel.queue_name)
                .query_async(&mut self.channel.connection.clone()),
        )
        .await?;
        if !restored {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "Redis delivery missing during shutdown",
            )
            .into());
        }
        Ok(())
    }
}

#[async_trait]
impl super::Delivery for Reservation {
    async fn wait_for_eta(
        &self,
        wait: futures::future::BoxFuture<'_, ()>,
    ) -> Result<bool, BrokerError> {
        // Return the actual slot while sleeping. Cancellation at either await
        // leaves no extra capacity, and the processing lease keeps renewing.
        let slots = self
            .permit
            .lock()
            .await
            .take()
            .map(|permit| permit.semaphore().clone());
        let mut shutdown = self.shutdown.clone();
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                self.restore().await?;
                Ok(false)
            }
            permit = async {
                wait.await;
                match slots {
                    Some(slots) => Some(slots.acquire_owned().await.expect("prefetch semaphore never closed")),
                    None => None,
                }
            } => {
                *self.permit.lock().await = permit;
                Ok(true)
            }
        }
    }

    async fn resend(
        &self,
        _broker: &dyn Broker,
        _eta: Option<DateTime<Utc>>,
    ) -> Result<(), BrokerError> {
        delivery_io(
            &self.shutdown,
            &self.key,
            "retry",
            self.channel.resend_task(&self.delivery),
        )
        .await
    }

    async fn remove(&self) -> Result<(), BrokerError> {
        delivery_io(
            &self.shutdown,
            &self.key,
            "ack",
            redis::cmd("DEL")
                .arg(&self.key)
                .query_async::<_, ()>(&mut self.channel.connection.clone()),
        )
        .await?;
        self.renewal.abort();
        self.permit.lock().await.take();
        Ok(())
    }

    async fn ack(&self) -> Result<(), BrokerError> {
        self.remove().await
    }
}

impl TryDeserializeMessage for Reservation {
    fn try_deserialize_message(&self) -> Result<Message, ProtocolError> {
        self.delivery.try_deserialize_message()
    }
}

impl Stream for Consumer {
    type Item = Result<Box<dyn super::Delivery>, Box<dyn DeliveryError>>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<std::option::Option<<Self as futures::Stream>::Item>> {
        let mut polled_pop = if self.polled_pop.is_none() {
            Box::pin(
                self.channel
                    .clone()
                    .fetch_task(self.shutdown.subscribe(), self.slots.clone()),
            )
        } else {
            self.polled_pop.take().unwrap()
        };
        if let Poll::Ready(item) = Future::poll(polled_pop.as_mut(), cx) {
            match item {
                Ok(Some(item)) => Poll::Ready(Some(Ok(Box::new(item)))),
                Ok(None) => Poll::Ready(None),
                Err(err) => {
                    (self.error_handler)(err);
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        } else {
            self.polled_pop = Some(polled_pop);
            Poll::Pending
        }
    }
}

#[async_trait]
impl Broker for RedisBroker {
    /// Consume messages from a queue.
    ///
    /// If the connection is successful, this should return a future stream of `Result`s where an `Ok`
    /// value is a [`Self::Delivery`](trait.Broker.html#associatedtype.Delivery)
    /// type that can be coerced into a [`Message`](protocol/struct.Message.html)
    /// and an `Err` value is a
    /// [`Self::DeliveryError`](trait.Broker.html#associatedtype.DeliveryError) type.
    async fn consume(
        &self,
        queue: &str,
        error_handler: Box<dyn Fn(BrokerError) + Send + Sync + 'static>,
    ) -> Result<(String, Box<dyn DeliveryStream>), BrokerError> {
        let consumer = Consumer {
            channel: Channel {
                ttl: self.ttl,
                connection: self.manager.clone(),
                queue_name: queue.to_string(),
                delivery_info: self.delivery_info.clone(),
            },
            shutdown: self.shutdown.clone(),
            error_handler,
            polled_pop: None,
            slots: self.slots.clone(),
        };

        // Create unique consumer tag.
        let mut buffer = Uuid::encode_buffer();
        let uuid = Uuid::new_v4().hyphenated().encode_lower(&mut buffer);
        let consumer_tag = uuid.to_owned();

        Ok((consumer_tag, Box::new(consumer)))
    }

    async fn cancel(&self, _consumer_tag: &str) -> Result<(), BrokerError> {
        // The app cancels all queues together on warm shutdown.
        self.shutdown.send_replace(self.shutdown_timeout);
        Ok(())
    }

    async fn drain(&self) {
        self.shutdown.closed().await;
    }

    /// Acknowledge a [`Delivery`](trait.Broker.html#associatedtype.Delivery) for deletion.
    async fn ack(&self, delivery: &dyn super::Delivery) -> Result<(), BrokerError> {
        delivery.remove().await
    }

    /// Retry a delivery.
    async fn retry(
        &self,
        delivery: &dyn super::Delivery,
        eta: Option<DateTime<Utc>>,
    ) -> Result<(), BrokerError> {
        delivery.resend(self, eta).await?;
        // self.ack(delivery).await?;
        Ok(())
    }

    /// Send a [`Message`](protocol/struct.Message.html) into a queue.
    async fn send(&self, message: &Message, queue: &str) -> Result<(), BrokerError> {
        Channel::new(
            self.ttl,
            self.manager.clone(),
            queue.to_string(),
            self.delivery_info.clone(),
        )
        .send_task(message)
        .await?;
        Ok(())
    }

    // Redis handles ETA waits on the reservation itself. Changing the global
    // limit would leak capacity if retry or acknowledgement failed.
    async fn increase_prefetch_count(&self) -> Result<(), BrokerError> {
        Ok(())
    }

    async fn decrease_prefetch_count(&self) -> Result<(), BrokerError> {
        Ok(())
    }

    /// Clone all channels and connection.
    async fn close(&self) -> Result<(), BrokerError> {
        let mut conn = self.manager.clone();
        redis::cmd("QUIT").query_async::<_, ()>(&mut conn).await?;
        Ok(())
    }

    fn safe_url(&self) -> String {
        let parsed_url = redis::parse_redis_url(&self.uri[..]);
        match parsed_url {
            Some(url) => format!(
                "{}://{}:***@{}:{}/{}",
                url.scheme(),
                url.username(),
                url.host_str().unwrap(),
                url.port().unwrap(),
                url.path(),
            ),
            None => {
                error!("Invalid redis url.");
                String::from("")
            }
        }
    }

    async fn reconnect(&self, connection_timeout: u32) -> Result<(), BrokerError> {
        // The app owns the retry count and delay. Streams have already
        // stopped, so leave the shared prefetch budget intact across attempts.
        let mut conn = self.manager.clone();
        let ping = redis::cmd("PING");
        let reply: String = tokio::time::timeout(
            std::time::Duration::from_secs(connection_timeout.into()),
            ping.query_async(&mut conn),
        )
        .await
        .map_err(|_| BrokerError::NotConnected)??;
        if reply == "PONG" {
            Ok(())
        } else {
            Err(BrokerError::NotConnected)
        }
    }

    #[cfg(test)]
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod retention_tests {
    use super::*;
    use crate::broker::Delivery as _;
    use redis::AsyncCommands;
    const MESSAGE: &str = r#"{"body":"W10=","content-type":"application/json","content-encoding":"utf-8","headers":{"id":"same","task":"test","timelimit":[null,null]},"properties":{"correlation_id":"same","delivery_tag":"tag","body_encoding":"base64"}}"#;

    #[tokio::test]
    #[ignore = "requires RETENTION_TEST_REDIS_URL pointing to disposable Redis"]
    async fn independent_retry_ack_renewal_and_abandonment() {
        let client = Client::open(std::env::var("RETENTION_TEST_REDIS_URL").unwrap()).unwrap();
        let mut conn = client.get_tokio_connection_manager().await.unwrap();
        let queue = Uuid::new_v4().to_string();
        let channel = Channel::new(
            2,
            conn.clone(),
            queue.clone(),
            DeliveryInfo::for_redis_default(),
        );

        let _: () = conn.lpush(&queue, MESSAGE).await.unwrap();
        let (shutdown, _) = watch::channel(Duration::ZERO);
        let first = channel
            .clone()
            .fetch_task(shutdown.subscribe(), None)
            .await
            .unwrap()
            .expect("expected a delivery");
        assert!(!format!("{first:?}").contains("W10="));
        assert_eq!(conn.get::<_, String>(&first.key).await.unwrap(), MESSAGE);
        assert!(matches!(
            conn.ttl::<_, i64>(&first.key).await.unwrap(),
            1..=2
        ));
        channel.resend_task(&first.delivery).await.unwrap();
        let retry = channel
            .fetch_task(shutdown.subscribe(), None)
            .await
            .unwrap()
            .expect("expected a delivery");
        assert_eq!(retry.delivery.headers.retries, Some(1));
        assert_ne!(first.key, retry.key);
        first.ack().await.unwrap();
        assert!(!conn.exists::<_, bool>(&first.key).await.unwrap());
        let key = retry.key.clone();
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert!(conn.exists::<_, bool>(&key).await.unwrap());
        drop(retry);
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert!(!conn.exists::<_, bool>(&key).await.unwrap());
    }

    #[tokio::test]
    #[ignore = "requires RETENTION_TEST_REDIS_URL pointing to disposable Redis"]
    async fn shared_prefetch_keeps_second_queue_intact_until_ack() {
        use futures::StreamExt;
        use tokio::time::{timeout, Duration};
        let url = std::env::var("RETENTION_TEST_REDIS_URL").unwrap();
        let broker = Box::new(RedisBrokerBuilder::new(&url))
            .prefetch_count(1)
            .build(2)
            .await
            .unwrap();
        let mut broker = broker.into_any().downcast::<RedisBroker>().unwrap();
        broker.ttl = 1;
        let mut conn = broker.manager.clone();
        let a = Uuid::new_v4().to_string();
        let b = Uuid::new_v4().to_string();
        let _: () = conn.lpush(&a, MESSAGE).await.unwrap();
        let _: () = conn.lpush(&b, MESSAGE).await.unwrap();
        let (_, mut first) = broker
            .consume(&a, Box::new(|_| panic!("consumer error")))
            .await
            .unwrap();
        let (_, mut second) = broker
            .consume(&b, Box::new(|_| panic!("consumer error")))
            .await
            .unwrap();
        let delivery = tokio::select! {
            biased;
            item = first.next() => item.unwrap().unwrap_or_else(|err| panic!("{}", err)),
            _ = second.next() => panic!("second queue exceeded shared prefetch"),
        };
        assert!(timeout(Duration::from_millis(1300), second.next())
            .await
            .is_err());
        assert_eq!(conn.llen::<_, usize>(&b).await.unwrap(), 1);
        broker.reconnect(2).await.unwrap();
        broker.ack(delivery.as_ref()).await.unwrap();
        let next = timeout(Duration::from_secs(2), second.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_or_else(|err| panic!("{}", err));
        broker.ack(next.as_ref()).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires RETENTION_TEST_REDIS_URL pointing to disposable Redis"]
    async fn eta_reacquires_capacity_and_failed_retry_does_not_inflate_it() {
        let url = std::env::var("RETENTION_TEST_REDIS_URL").unwrap();
        let broker = Box::new(RedisBrokerBuilder::new(&url))
            .prefetch_count(1)
            .build(2)
            .await
            .unwrap();
        let broker = broker.into_any().downcast::<RedisBroker>().unwrap();
        let slots = broker.slots.clone().unwrap();
        let mut conn = broker.manager.clone();
        let queue = Uuid::new_v4().to_string();
        let channel = Channel::new(
            broker.ttl,
            conn.clone(),
            queue.clone(),
            DeliveryInfo::for_redis_default(),
        );
        let _: () = conn.lpush(&queue, MESSAGE).await.unwrap();
        let cancelled = channel
            .clone()
            .fetch_task(broker.shutdown.subscribe(), Some(slots.clone()))
            .await
            .unwrap()
            .expect("expected a delivery");
        let cancelled_key = cancelled.key.clone();
        broker.increase_prefetch_count().await.unwrap();
        {
            let mut wait = cancelled.wait_for_eta(Box::pin(futures::future::pending()));
            assert!(futures::poll!(&mut wait).is_pending());
            assert_eq!(slots.available_permits(), 1);
        }
        drop(cancelled);
        assert_eq!(slots.available_permits(), 1);

        let _: () = conn.lpush(&queue, MESSAGE).await.unwrap();
        let delivery = channel
            .fetch_task(broker.shutdown.subscribe(), Some(slots.clone()))
            .await
            .unwrap()
            .expect("expected a delivery");
        let key = delivery.key.clone();
        broker.increase_prefetch_count().await.unwrap();
        let (due, signal) = tokio::sync::oneshot::channel();
        {
            let wait = delivery.wait_for_eta(Box::pin(async { signal.await.unwrap() }));
            tokio::pin!(wait);
            assert!(futures::poll!(&mut wait).is_pending());
            let other = slots.try_acquire().unwrap();
            assert_eq!(slots.available_permits(), 0);
            due.send(()).unwrap();
            assert!(futures::poll!(&mut wait).is_pending());
            drop(other);
            assert!(wait.await.unwrap());
        }
        assert_eq!(slots.available_permits(), 0);
        // Force LPUSH to fail. The app exits without ACK or decrease_prefetch_count.
        let _: () = conn.set(&queue, "wrong type").await.unwrap();
        assert!(broker.retry(&delivery, None).await.is_err());
        drop(delivery);
        assert_eq!(slots.available_permits(), 1);
        let _: () = conn.del(&[queue, key, cancelled_key][..]).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires RETENTION_TEST_REDIS_URL pointing to disposable Redis"]
    async fn shutdown_requeues_sleeping_and_due_deliveries_before_drain() {
        use futures::StreamExt;
        use tokio::time::{timeout, Duration};
        let url = std::env::var("RETENTION_TEST_REDIS_URL").unwrap();
        let broker = Box::new(RedisBrokerBuilder::new(&url))
            .prefetch_count(1)
            .build(2)
            .await
            .unwrap();
        let broker = broker.into_any().downcast::<RedisBroker>().unwrap();
        let mut conn = broker.manager.clone();
        for due in [false, true] {
            let queue = Uuid::new_v4().to_string();
            let _: () = conn.lpush(&queue, MESSAGE).await.unwrap();
            let (tag, mut consumer) = broker
                .consume(&queue, Box::new(|_| panic!("consumer error")))
                .await
                .unwrap();
            let delivery = consumer
                .next()
                .await
                .unwrap()
                .unwrap_or_else(|err| panic!("{}", err));
            let (wake, signal) = tokio::sync::oneshot::channel();
            let wait = delivery.wait_for_eta(Box::pin(async { signal.await.unwrap() }));
            tokio::pin!(wait);
            assert!(futures::poll!(&mut wait).is_pending());
            let active = broker.slots.as_ref().unwrap().try_acquire().unwrap();
            if due {
                wake.send(()).unwrap();
                assert!(futures::poll!(&mut wait).is_pending());
            }
            broker.cancel(&tag).await.unwrap();
            drop(consumer);
            let drain = broker.drain();
            tokio::pin!(drain);
            assert!(futures::poll!(&mut drain).is_pending());
            assert!(!timeout(Duration::from_secs(2), &mut wait)
                .await
                .unwrap()
                .unwrap());
            drop(active);
            assert_eq!(conn.rpop::<_, String>(&queue, None).await.unwrap(), MESSAGE);
            assert_eq!(conn.llen::<_, usize>(&queue).await.unwrap(), 0);
        }
        timeout(Duration::from_secs(2), broker.drain())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires RETENTION_TEST_REDIS_URL pointing to disposable Redis"]
    async fn failed_shutdown_requeue_preserves_lease_and_active_ack() {
        let url = std::env::var("RETENTION_TEST_REDIS_URL").unwrap();
        let broker = RedisBrokerBuilder::new(&url).build(2).await.unwrap();
        let broker = broker.into_any().downcast::<RedisBroker>().unwrap();
        let mut conn = broker.manager.clone();
        let queue = Uuid::new_v4().to_string();
        let channel = Channel::new(
            broker.ttl,
            conn.clone(),
            queue.clone(),
            DeliveryInfo::for_redis_default(),
        );
        let _: () = conn.lpush(&queue, &[MESSAGE, MESSAGE][..]).await.unwrap();
        let delayed = channel
            .clone()
            .fetch_task(broker.shutdown.subscribe(), None)
            .await
            .unwrap()
            .expect("expected a delivery");
        let active = channel
            .fetch_task(broker.shutdown.subscribe(), None)
            .await
            .unwrap()
            .expect("expected a delivery");
        // Shutdown can start even before the spawned ETA handler is first polled.
        broker.cancel("test").await.unwrap();
        let _: () = conn.set(&queue, "wrong type").await.unwrap();
        assert!(delayed
            .wait_for_eta(Box::pin(futures::future::ready(())))
            .await
            .is_err());
        assert_eq!(conn.get::<_, String>(&delayed.key).await.unwrap(), MESSAGE);
        let _: () = conn.del(&[queue, delayed.key.clone()][..]).await.unwrap();
        drop(delayed);
        let drain = broker.drain();
        tokio::pin!(drain);
        assert!(futures::poll!(&mut drain).is_pending());
        active.ack().await.unwrap();
        assert!(!conn.exists::<_, bool>(&active.key).await.unwrap());
        drop(active);
        assert!(futures::poll!(&mut drain).is_ready());
    }

    #[tokio::test]
    #[ignore = "requires RETENTION_TEST_REDIS_URL pointing to disposable Redis"]
    async fn shutdown_restores_an_unpolled_reservation_exactly_once() {
        use futures::StreamExt;
        use tokio::time::{timeout, Duration};
        let url = std::env::var("RETENTION_TEST_REDIS_URL").unwrap();
        let broker = Box::new(RedisBrokerBuilder::new(&url))
            .prefetch_count(1)
            .build(2)
            .await
            .unwrap();
        let broker = broker.into_any().downcast::<RedisBroker>().unwrap();
        let mut conn = broker.manager.clone();
        let queue = Uuid::new_v4().to_string();
        let other = Uuid::new_v4().to_string();
        let _: () = conn.lpush(&queue, MESSAGE).await.unwrap();
        let _: () = conn.lpush(&other, MESSAGE).await.unwrap();
        let (tag, mut consumer) = broker
            .consume(&queue, Box::new(|_| panic!("consumer error")))
            .await
            .unwrap();
        let (other_tag, mut blocked) = broker
            .consume(&other, Box::new(|_| panic!("consumer error")))
            .await
            .unwrap();

        // Poll once to dispatch EVAL, then withhold the next poll as if SIGTERM
        // won the app's select. LLEN confirms Redis has already popped the task.
        assert!(futures::poll!(consumer.next()).is_pending());
        assert!(futures::poll!(blocked.next()).is_pending());
        timeout(Duration::from_secs(2), async {
            while conn.llen::<_, usize>(&queue).await.unwrap() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        broker.cancel(&tag).await.unwrap();
        broker.cancel(&other_tag).await.unwrap();
        timeout(Duration::from_secs(2), async {
            // A consumer waiting for capacity must exit even before the
            // in-flight reservation releases the only prefetch slot.
            blocked.drain_pending().await.unwrap();
            consumer.drain_pending().await.unwrap();
            consumer.drain_pending().await.unwrap();
            drop(blocked);
            drop(consumer);
            broker.drain().await;
        })
        .await
        .unwrap();
        assert_eq!(broker.slots.as_ref().unwrap().available_permits(), 1);
        for key in [&queue, &other] {
            assert_eq!(conn.rpop::<_, String>(key, None).await.unwrap(), MESSAGE);
            assert_eq!(conn.llen::<_, usize>(key).await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn shutdown_bounds_stalled_delivery_commands() {
        use futures::StreamExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::time::{timeout, Duration};

        for operation in ["reserve", "restore", "ack", "retry"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("redis://{}", listener.local_addr().unwrap());
            let broker = Box::new(RedisBrokerBuilder::new(&url))
                .prefetch_count(1)
                .build(1)
                .await
                .unwrap();
            let broker = broker.into_any().downcast::<RedisBroker>().unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            let (tag, mut consumer) = broker
                .consume("test", Box::new(|_| panic!("consumer error")))
                .await
                .unwrap();
            // Keep the socket open but withhold the selected command's reply.
            assert!(futures::poll!(consumer.next()).is_pending());
            let mut buf = [0; 1024];
            let n = timeout(Duration::from_secs(2), socket.read(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0);
            if operation == "reserve" {
                // The same in-flight command must survive past the one-second
                // broker timeout until shutdown actually starts.
                assert!(timeout(Duration::from_millis(1100), consumer.next())
                    .await
                    .is_err());
            } else {
                socket
                    .write_all(format!("${}\r\n{MESSAGE}\r\n", MESSAGE.len()).as_bytes())
                    .await
                    .unwrap();
            }
            let err = timeout(Duration::from_secs(3), async {
                if matches!(operation, "reserve" | "restore") {
                    broker.cancel(&tag).await.unwrap();
                    consumer.drain_pending().await
                } else {
                    let delivery = consumer
                        .next()
                        .await
                        .unwrap()
                        .unwrap_or_else(|err| panic!("{}", err));
                    broker.cancel(&tag).await.unwrap();
                    if operation == "ack" {
                        broker.ack(delivery.as_ref()).await
                    } else {
                        broker.retry(delivery.as_ref(), None).await
                    }
                }
            })
            .await
            .expect("stalled Redis blocked shutdown")
            .unwrap_err();
            assert!(
                matches!(err, BrokerError::IoError(ref io) if io.kind() == std::io::ErrorKind::TimedOut)
            );
            assert!(err.to_string().contains(operation));
            assert!(err.to_string().contains("_celery.test_processing:"));
            assert!(!err.to_string().contains("W10="));
            assert_eq!(broker.slots.as_ref().unwrap().available_permits(), 1);
            timeout(Duration::from_secs(1), broker.drain())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn reconnect_times_out_without_changing_prefetch() {
        use tokio::time::{timeout, Duration};
        // A TCP connection that never replies to PING must not block the app's retry loop.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}", listener.local_addr().unwrap());
        let builder = Box::new(RedisBrokerBuilder::new(&url)).prefetch_count(1);
        let broker = timeout(Duration::from_secs(2), builder.build(2))
            .await
            .unwrap()
            .unwrap();
        let broker = broker.into_any().downcast::<RedisBroker>().unwrap();
        let error = timeout(Duration::from_secs(2), broker.reconnect(1))
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.is_connection_error());
        assert_eq!(broker.slots.as_ref().unwrap().available_permits(), 1);
    }
}
