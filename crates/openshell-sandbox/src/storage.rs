// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Embedded storage capability support for `storage.local`.
//!
//! The supervisor can optionally start a local Cogbox service and route
//! intercepted `storage.local` HTTPS traffic to it.

use miette::{IntoDiagnostic, Result};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::Stdio;
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::{Duration, sleep, timeout};
use tracing::{info, warn};

#[derive(Debug, Clone)]
pub struct StorageContext {
    upstream_addr: SocketAddr,
}

impl StorageContext {
    pub const fn new(upstream_addr: SocketAddr) -> Self {
        Self { upstream_addr }
    }

    pub const fn upstream_addr(&self) -> SocketAddr {
        self.upstream_addr
    }
}

#[derive(Debug)]
pub struct EmbeddedStorageHandle {
    child: Child,
}

impl Drop for EmbeddedStorageHandle {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

fn parse_bool_env(name: &str) -> bool {
    match std::env::var(name) {
        Ok(value) => matches!(value.as_str(), "1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON"),
        Err(_) => false,
    }
}

fn env_or_default(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_u16(name: &str, default: u16) -> Result<u16> {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<u16>()
            .into_diagnostic()
            .map_err(|e| miette::miette!("{name} must be a valid port: {e}")),
        Err(_) => Ok(default),
    }
}

pub async fn maybe_start_embedded_storage() -> Result<(
    Option<std::sync::Arc<StorageContext>>,
    Option<EmbeddedStorageHandle>,
)> {
    if !parse_bool_env("OPENSHELL_STORAGE_COGBOX_ENABLE") {
        return Ok((None, None));
    }

    let host = env_or_default("OPENSHELL_STORAGE_COGBOX_HOST", "127.0.0.1");
    let port = env_u16("OPENSHELL_STORAGE_COGBOX_PORT", 7766)?;
    let python = env_or_default("OPENSHELL_STORAGE_COGBOX_PYTHON", "python3");
    let cogbox_src = std::env::var("OPENSHELL_STORAGE_COGBOX_SRC").map_err(|_| {
        miette::miette!("OPENSHELL_STORAGE_COGBOX_SRC is required when embedded storage is enabled")
    })?;
    let audit_db = env_or_default(
        "OPENSHELL_STORAGE_COGBOX_AUDIT_DB",
        "/tmp/cogbox-audit.sqlite3",
    );
    let manaphy_cli = std::env::var("OPENSHELL_STORAGE_MANAPHY_CLI").map_err(|_| {
        miette::miette!("OPENSHELL_STORAGE_MANAPHY_CLI is required when embedded storage is enabled")
    })?;
    let manaphy_db = env_or_default("OPENSHELL_STORAGE_MANAPHY_DB", "/tmp/manaphy.duckdb");
    let shared_secret = env_or_default("OPENSHELL_STORAGE_SHARED_SECRET", "dev-secret");
    let manaphy_backend = std::env::var("OPENSHELL_STORAGE_MANAPHY_BACKEND").ok();

    let mut cmd = Command::new(python);
    cmd.arg("-m")
        .arg("cogbox.cli")
        .arg("serve")
        .arg("--host")
        .arg(&host)
        .arg("--port")
        .arg(port.to_string())
        .arg("--audit-db")
        .arg(&audit_db)
        .arg("--manaphy-cli")
        .arg(&manaphy_cli)
        .arg("--manaphy-db")
        .arg(&manaphy_db)
        .arg("--shared-secret")
        .arg(&shared_secret)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());

    if let Some(backend) = manaphy_backend {
        cmd.arg("--manaphy-backend").arg(backend);
    }

    let merged_pythonpath = match std::env::var("PYTHONPATH") {
        Ok(existing) if !existing.is_empty() => format!("{cogbox_src}:{existing}"),
        _ => cogbox_src,
    };
    cmd.env("PYTHONPATH", merged_pythonpath);

    let child = cmd.spawn().into_diagnostic()?;
    let upstream_ip: IpAddr = host
        .parse::<IpAddr>()
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let upstream_addr = SocketAddr::new(upstream_ip, port);

    wait_for_upstream(upstream_addr).await?;

    info!(
        upstream_addr = %upstream_addr,
        audit_db = %audit_db,
        manaphy_db = %manaphy_db,
        "Embedded storage service is ready"
    );

    Ok((
        Some(std::sync::Arc::new(StorageContext::new(upstream_addr))),
        Some(EmbeddedStorageHandle { child }),
    ))
}

async fn wait_for_upstream(addr: SocketAddr) -> Result<()> {
    let deadline = Duration::from_secs(15);
    timeout(deadline, async move {
        loop {
            match TcpStream::connect(addr).await {
                Ok(stream) => {
                    drop(stream);
                    return Ok::<(), miette::Report>(());
                }
                Err(error) => {
                    warn!(upstream_addr = %addr, error = %error, "Waiting for embedded storage service");
                    sleep(Duration::from_millis(250)).await;
                }
            }
        }
    })
    .await
    .map_err(|_| miette::miette!("embedded storage service did not become ready within 15 seconds"))??;
    Ok(())
}
