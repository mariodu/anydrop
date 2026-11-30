use anyhow::{Context, Result};
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::protocol::PeerOs;

pub const MDNS_SERVICE_TYPE: &str = "_anydrop._udp.local.";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredPeer {
    pub device_id: Uuid,
    pub device_name: String,
    pub os: PeerOs,
    pub cert_fingerprint_prefix: String,
    pub addresses: Vec<SocketAddr>,
    pub fullname: String,
}

#[derive(Debug, Clone)]
pub enum DiscoveryEvent {
    PeerUp(DiscoveredPeer),
    PeerDown(Uuid),
}

pub struct MdnsDiscovery {
    daemon: ServiceDaemon,
    fullname: String,
    by_fullname: Arc<Mutex<HashMap<String, Uuid>>>,
}

impl MdnsDiscovery {
    pub fn start(
        local_id: Uuid,
        local_name: &str,
        local_os: PeerOs,
        cert_fp: &str,
        listen_port: u16,
        discoverable: bool,
        event_tx: mpsc::UnboundedSender<DiscoveryEvent>,
    ) -> Result<Self> {
        let daemon = ServiceDaemon::new().context("failed to initialize mDNS-SD daemon")?;
        let short_id = &local_id.to_string()[..8];
        let instance_name = format!("anydrop-{}", short_id);
        let host_label = format!("anydrop-{}.local.", short_id);
        let fp_prefix: String = cert_fp.chars().take(16).collect();
        let id_str = local_id.to_string();

        let props = [
            ("id", id_str.as_str()),
            ("name", local_name),
            ("os", local_os.as_str()),
            ("fp", fp_prefix.as_str()),
            ("ver", "1"),
        ];

        let service_info = ServiceInfo::new(
            MDNS_SERVICE_TYPE,
            &instance_name,
            &host_label,
            "",
            listen_port,
            &props[..],
        )
        .context("failed building mDNS ServiceInfo")?
        .enable_addr_auto();

        let fullname = service_info.get_fullname().to_string();
        if discoverable {
            daemon
                .register(service_info)
                .context("failed registering mDNS service")?;
            info!(%fullname, listen_port, "registered mDNS service");
        }

        let browse_rx = daemon
            .browse(MDNS_SERVICE_TYPE)
            .context("failed starting mDNS browser")?;

        let by_fullname = Arc::new(Mutex::new(HashMap::<String, Uuid>::new()));
        let map_clone = by_fullname.clone();

        tokio::spawn(async move {
            while let Ok(ev) = browse_rx.recv_async().await {
                match ev {
                    ServiceEvent::ServiceResolved(info) => {
                        let Some(id_raw) = info.get_property_val_str("id") else {
                            continue;
                        };
                        let Ok(peer_id) = Uuid::parse_str(id_raw) else {
                            continue;
                        };
                        if peer_id == local_id {
                            continue;
                        }
                        let name = info
                            .get_property_val_str("name")
                            .unwrap_or("Unknown Device")
                            .to_string();
                        let os = info
                            .get_property_val_str("os")
                            .map(PeerOs::from_tag)
                            .unwrap_or(PeerOs::Unknown);
                        let fp_pref = info.get_property_val_str("fp").unwrap_or("").to_string();
                        let port = info.get_port();

                        let mut ips: Vec<IpAddr> = info.get_addresses().iter().copied().collect();
                        // Prioritize non-loopback IPv4 LAN addresses first, then IPv6
                        ips.sort_by_key(|ip| match ip {
                            IpAddr::V4(v4) if !v4.is_loopback() && !v4.is_link_local() => 0,
                            IpAddr::V4(v4) if !v4.is_loopback() => 1,
                            IpAddr::V6(v6) if !v6.is_loopback() => 2,
                            _ => 3,
                        });
                        let addrs: Vec<SocketAddr> =
                            ips.into_iter().map(|ip| SocketAddr::new(ip, port)).collect();
                        if addrs.is_empty() {
                            continue;
                        }

                        let fname = info.get_fullname().to_string();
                        map_clone.lock().insert(fname.clone(), peer_id);

                        debug!(%peer_id, %name, ?addrs, "mDNS resolved peer");
                        let _ = event_tx.send(DiscoveryEvent::PeerUp(DiscoveredPeer {
                            device_id: peer_id,
                            device_name: name,
                            os,
                            cert_fingerprint_prefix: fp_pref,
                            addresses: addrs,
                            fullname: fname,
                        }));
                    }
                    ServiceEvent::ServiceRemoved(_ty, fname) => {
                        if let Some(peer_id) = map_clone.lock().remove(&fname) {
                            debug!(%peer_id, %fname, "mDNS peer removed");
                            let _ = event_tx.send(DiscoveryEvent::PeerDown(peer_id));
                        }
                    }
                    _ => {}
                }
            }
        });

        Ok(Self {
            daemon,
            fullname,
            by_fullname,
        })
    }

    pub fn shutdown(&self) {
        let _ = self.daemon.unregister(&self.fullname);
        if let Err(e) = self.daemon.shutdown() {
            warn!("mDNS shutdown notice: {}", e);
        }
        self.by_fullname.lock().clear();
    }
}

pub fn local_lan_ips() -> Vec<IpAddr> {
    let mut out = Vec::new();
    if let Ok(ifaces) = if_addrs::get_if_addrs() {
        for iface in ifaces {
            if iface.is_loopback() {
                continue;
            }
            let ip = iface.ip();
            if matches!(ip, IpAddr::V4(_)) {
                out.push(ip);
            }
        }
    }
    out
}
