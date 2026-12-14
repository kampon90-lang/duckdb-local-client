use duckdb::{Connection, InterruptHandle};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{broadcast, watch};

pub const PREFERRED_PORT: u16 = 42130;
pub const DEFAULT_SHUTDOWN_GRACE_SECS: u64 = 30;
pub const DEFAULT_STARTUP_TIMEOUT_SECS: u64 = 60;

#[derive(Clone, Default)]
pub struct ResourceConfig {
    pub memory_limit: Option<String>,
    pub temp_directory: Option<String>,
    pub threads: Option<u32>,
}

#[derive(Clone)]
pub struct AppState {
    pub conn: Arc<Mutex<Connection>>,
    pub meta_conn: Arc<Mutex<Connection>>,
    pub interrupt: Arc<Mutex<Arc<InterruptHandle>>>,
    pub db_path: Arc<Mutex<Option<String>>>,
    pub resource_cfg: Arc<Mutex<ResourceConfig>>,
    pub shutdown_tx: watch::Sender<bool>,
    pub ws_events_tx: broadcast::Sender<String>,
    pub active_clients: Arc<AtomicUsize>,
    pub ever_connected: Arc<AtomicBool>,
    pub session_token: Arc<String>,
    pub bound_port: u16,
    pub using_fallback_port: bool,
    pub shutdown_grace_secs: u64,
}

impl AppState {
    pub fn trigger_interrupt(&self) {
        if let Ok(guard) = self.interrupt.lock() {
            guard.interrupt();
        }
    }

    pub fn current_db_info(&self) -> (String, Option<String>) {
        current_db_info(&self.db_path)
    }

    pub fn swap_connection(
        &self,
        new_conn: Connection,
        new_path: Option<String>,
    ) -> Result<(), String> {
        let new_meta = new_conn
            .try_clone()
            .map_err(|e| format!("ไม่สามารถสร้าง metadata connection ได้: {e}"))?;
        let new_interrupt = new_conn.interrupt_handle();

        // ล็อกตามลำดับ conn -> meta_conn เสมอเพื่อป้องกัน deadlock
        let mut conn_guard = self
            .conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Database Connection ได้".to_string())?;
        let mut meta_guard = self
            .meta_conn
            .lock()
            .map_err(|_| "ไม่สามารถเข้าถึง Metadata Connection ได้".to_string())?;

        *conn_guard = new_conn;
        *meta_guard = new_meta;

        if let Ok(mut ig) = self.interrupt.lock() {
            *ig = new_interrupt;
        }
        if let Ok(mut dp) = self.db_path.lock() {
            *dp = new_path;
        }
        Ok(())
    }
}

pub fn current_db_info(db_path_mutex: &Mutex<Option<String>>) -> (String, Option<String>) {
    let path = db_path_mutex.lock().ok().and_then(|g| g.clone());
    let label = match &path {
        Some(p) => Path::new(p)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(p.as_str())
            .to_string(),
        None => ":memory:".to_string(),
    };
    (label, path)
}

pub fn configured_shutdown_grace_secs() -> u64 {
    std::env::var("DUCK_UI_SHUTDOWN_GRACE_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|v| v.clamp(1, 3600))
        .unwrap_or(DEFAULT_SHUTDOWN_GRACE_SECS)
}

pub fn configured_startup_timeout_secs() -> u64 {
    std::env::var("DUCK_UI_STARTUP_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|v| v.clamp(5, 3600))
        .unwrap_or(DEFAULT_STARTUP_TIMEOUT_SECS)
}

pub struct ClientGuard {
    state: AppState,
}

impl ClientGuard {
    pub fn new(state: AppState) -> Self {
        state.ever_connected.store(true, Ordering::SeqCst);
        state.active_clients.fetch_add(1, Ordering::SeqCst);
        Self { state }
    }
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        let prev = self.state.active_clients.fetch_sub(1, Ordering::SeqCst);
        if prev == 1 && !*self.state.shutdown_tx.borrow() {
            let state = self.state.clone();
            let grace = state.shutdown_grace_secs;
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(grace)).await;
                if state.active_clients.load(Ordering::SeqCst) == 0 {
                    state.trigger_interrupt();
                    let _ = state.shutdown_tx.send(true);
                }
            });
        }
    }
}
