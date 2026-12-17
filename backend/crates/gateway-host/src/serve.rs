//! HTTP 监听、关闭信号与停止时的原子连接注册

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use gateway_core::lifecycle::CancellationToken;
use gateway_core::lifecycle::{ConnectionDraining, ConnectionGuard, ConnectionLifecycle};

const DRAINING_BIT: usize = 1usize << (usize::BITS - 1);
const ACTIVE_MASK: usize = !DRAINING_BIT;

/// 从使用固定延迟交接的版本升级时，旧进程可能尚未释放监听端口，
/// 因此对 AddrInUse 保留有限重试窗口
const BIND_RETRY_WINDOW: Duration = Duration::from_secs(10);
const BIND_RETRY_MAX_DELAY: Duration = Duration::from_secs(1);

pub struct ConnectionTracker {
    state: Arc<ConnectionState>,
    cancellation: CancellationToken,
}

struct ConnectionState {
    value: AtomicUsize,
    idle: tokio::sync::Notify,
}

impl ConnectionTracker {
    #[must_use]
    pub fn new(cancellation: CancellationToken) -> Self {
        Self {
            state: Arc::new(ConnectionState {
                value: AtomicUsize::new(0),
                idle: tokio::sync::Notify::new(),
            }),
            cancellation,
        }
    }

    pub(crate) fn begin_draining(&self) {
        self.state.value.fetch_or(DRAINING_BIT, Ordering::AcqRel);
        self.cancellation.cancel();
    }
}

impl ConnectionLifecycle for ConnectionTracker {
    fn try_register(&self) -> Result<Box<dyn ConnectionGuard>, ConnectionDraining> {
        let mut observed = self.state.value.load(Ordering::Acquire);
        loop {
            if observed & DRAINING_BIT != 0 || observed & ACTIVE_MASK == ACTIVE_MASK {
                return Err(ConnectionDraining);
            }
            match self.state.value.compare_exchange_weak(
                observed,
                observed + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(Box::new(ActiveConnection {
                        state: Arc::clone(&self.state),
                    }));
                }
                Err(actual) => observed = actual,
            }
        }
    }

    fn cancellation(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    fn is_draining(&self) -> bool {
        self.state.value.load(Ordering::Acquire) & DRAINING_BIT != 0
    }
}

struct ActiveConnection {
    state: Arc<ConnectionState>,
}

impl ConnectionGuard for ActiveConnection {}

impl Drop for ActiveConnection {
    fn drop(&mut self) {
        if self.state.value.fetch_sub(1, Ordering::AcqRel) == (DRAINING_BIT | 1) {
            // 只有 serve 等待，最后一个 guard 提前释放时保留唤醒许可
            self.state.idle.notify_one();
        }
    }
}

/// 绑定失败即进程退出、服务彻底离线，因此 AddrInUse（典型为自重启交接
/// 时旧进程尚未关闭 listener）在窗口内指数退避重试；其他错误立即上抛
pub async fn bind_listener(address: &str) -> std::io::Result<tokio::net::TcpListener> {
    let deadline = tokio::time::Instant::now() + BIND_RETRY_WINDOW;
    let mut delay = Duration::from_millis(100);
    loop {
        match tokio::net::TcpListener::bind(address).await {
            Ok(listener) => return Ok(listener),
            Err(error)
                if error.kind() == std::io::ErrorKind::AddrInUse
                    && tokio::time::Instant::now() < deadline =>
            {
                tracing::warn!(target: "gateway_startup", address, "监听地址仍被占用，退避后重试绑定");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(BIND_RETRY_MAX_DELAY);
            }
            Err(error) => return Err(error),
        }
    }
}

pub(crate) async fn serve_router(
    router: Router,
    host: &str,
    port: u16,
    drain_timeout: Duration,
    cancellation: CancellationToken,
    connections: Arc<ConnectionTracker>,
) -> Result<(), ServeError> {
    let listener = bind_listener(&format!("{host}:{port}"))
        .await
        .map_err(ServeError::Bind)?;
    tracing::info!(target: "gateway_startup", pid = std::process::id(), host, port, "网关开始监听");

    let (stop_accepting, stopped) = tokio::sync::oneshot::channel::<()>();
    let serve = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        let _ = stopped.await;
    });
    let serve = std::future::IntoFuture::into_future(serve);
    tokio::pin!(serve);

    let drain = tokio::select! {
        result = &mut serve => return result.map_err(ServeError::Serve),
        drain = wait_for_shutdown(&cancellation) => drain,
    };
    connections.begin_draining();
    let _ = stop_accepting.send(());
    if drain {
        tracing::info!(target: "gateway_shutdown", "停止接入，等待在途请求完成");
        // HTTP 与升级后由 API 持有的 WebSocket 共用一次排空预算
        let drain_connections = async {
            serve.await.map_err(ServeError::Serve)?;
            while connections.state.value.load(Ordering::Acquire) & ACTIVE_MASK != 0 {
                connections.state.idle.notified().await;
            }
            Ok(())
        };
        match tokio::time::timeout(drain_timeout, drain_connections).await {
            Ok(result) => return result,
            Err(_) => {
                tracing::warn!(target: "gateway_shutdown", timeout_seconds = drain_timeout.as_secs(), "请求排空超时，取消剩余执行并进入收尾阶段")
            }
        }
    }
    Ok(())
}

pub(crate) async fn wait_for_shutdown(cancellation: &CancellationToken) -> bool {
    let interrupt = async {
        match tokio::signal::ctrl_c().await {
            Ok(()) => "sigint",
            Err(error) => {
                tracing::warn!(target: "gateway_shutdown", %error, "中断信号监听失败");
                "interrupt_listener_error"
            }
        }
    };
    #[cfg(unix)]
    let reason = {
        let terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
        match terminate {
            Ok(mut terminate) => {
                tokio::select! {
                    reason = interrupt => reason,
                    signal = terminate.recv() => {
                        if signal.is_some() { "sigterm" } else { "terminate_listener_closed" }
                    }
                    () = cancellation.cancelled() => "internal_cancellation",
                }
            }
            Err(error) => {
                tracing::warn!(target: "gateway_shutdown", %error, "终止信号监听注册失败，仅监听中断与内部关闭请求");
                tokio::select! {
                    reason = interrupt => reason,
                    () = cancellation.cancelled() => "internal_cancellation",
                }
            }
        }
    };
    #[cfg(not(unix))]
    let reason = tokio::select! {
        reason = interrupt => reason,
        () = cancellation.cancelled() => "internal_cancellation",
    };
    tracing::info!(target: "gateway_shutdown", pid = std::process::id(), reason, "收到关闭请求");
    cancellation.cancel();
    matches!(reason, "sigterm" | "sigint")
}

#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("failed to bind HTTP listener")]
    Bind(std::io::Error),
    #[error("HTTP server failed")]
    Serve(std::io::Error),
}
