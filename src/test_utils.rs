use std::net::TcpListener;

/// Reserve an OS-assigned loopback port until the returned listener is dropped.
/// Keep the listener alive when uniqueness or exclusive ownership is required.
pub fn reserve_port() -> std::io::Result<TcpListener> {
    TcpListener::bind("127.0.0.1:0")
}

/// Find an available loopback port, releasing it before returning.
/// Another bind may reuse this port; use `reserve_port` to retain ownership.
pub fn get_free_port() -> u16 {
    reserve_port()
        .expect("could not reserve a loopback port")
        .local_addr()
        .expect("bound listener has no local address")
        .port()
}

/// Get a free port for a specific protocol (for documentation purposes)
pub fn get_free_port_for(protocol: &str) -> u16 {
    let port = get_free_port();
    tracing::debug!("Allocated port {} for {} testing", port, protocol);
    port
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn test_unique_ports() {
        let mut ports = HashSet::new();
        let listeners: Vec<_> = (0..100)
            .map(|_| reserve_port().expect("could not reserve a loopback port"))
            .collect();
        for listener in &listeners {
            let port = listener.local_addr().unwrap().port();
            assert!(ports.insert(port), "Port {} was already allocated", port);
            assert!(port > 1024, "Port {} is in privileged range", port);
        }
    }

    #[test]
    fn test_ports_are_actually_free() {
        let listener = reserve_port().expect("could not reserve a loopback port");
        let address = listener.local_addr().unwrap();
        // The reservation itself owns the address, without a release/rebind race.
        assert_eq!(
            TcpListener::bind(address).unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        );
        drop(listener);
        // The compatibility helper still returns a valid non-privileged port,
        // but cannot promise that a future bind will succeed.
        assert!(get_free_port() > 1024);
    }
}
