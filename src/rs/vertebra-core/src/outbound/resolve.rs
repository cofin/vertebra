//! Address policy enforcement for outbound connections.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};

use super::client::AddressPolicy;

/// DNS resolver that drops addresses the configured [`AddressPolicy`] rejects.
pub(crate) struct PolicyResolver {
    pub(crate) policy: AddressPolicy,
}

impl Resolve for PolicyResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let policy = self.policy;
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let resolved: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|addr| policy.allows(addr.ip()))
                .collect();
            if resolved.is_empty() {
                return Err(
                    Box::new(AddressDenied(host)) as Box<dyn std::error::Error + Send + Sync>
                );
            }
            Ok(Box::new(resolved.into_iter()) as Addrs)
        })
    }
}

/// Resolver error raised when every resolved address fails the policy.
#[derive(Debug)]
pub(crate) struct AddressDenied(pub(crate) String);

impl std::fmt::Display for AddressDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "no address allowed by the address policy for host {}",
            self.0
        )
    }
}

impl std::error::Error for AddressDenied {}

/// Return whether `addr` is globally routable.
///
/// Loopback, private, link-local, shared (CGNAT), unspecified, multicast, broadcast,
/// documentation, benchmarking, reserved, IPv6 unique-local, and IPv4-mapped or -compatible
/// forms of those ranges are rejected.
pub fn is_public(addr: IpAddr) -> bool {
    match addr {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => is_public_v6(v6),
    }
}

const AWS_IMDS_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254);
const ALIBABA_IMDS_V4: Ipv4Addr = Ipv4Addr::new(100, 100, 100, 200);

/// Return whether `addr` is neither link-local, multicast, unspecified, broadcast,
/// deprecated site-local/6to4/local-NAT64, nor a cloud metadata endpoint.
///
/// Loopback, private, shared (CGNAT except `100.100.100.200`), and general IPv6 unique-local
/// addresses pass. IPv4-mapped, IPv4-compatible, and well-known NAT64 (`64:ff9b::/96`) forms are
/// checked as their embedded IPv4 address, so `::ffff:169.254.169.254`,
/// `64:ff9b::169.254.169.254`, and `::ffff:100.100.100.200` are refused. `fd00:ec2::254`,
/// `2002::/16`, `64:ff9b:1::/48`, and `fec0::/10` are also refused.
pub fn is_non_link_local(addr: IpAddr) -> bool {
    match addr {
        IpAddr::V4(v4) => is_non_link_local_v4(v4),
        IpAddr::V6(v6) => {
            if v6 == AWS_IMDS_V6 {
                return false;
            }
            if let Some(v4) = nat64_embedded_v4(v6).or_else(|| embedded_v4(v6)) {
                return is_non_link_local_v4(v4);
            }
            let segments = v6.segments();
            !(v6.is_unspecified()
                || v6.is_multicast()
                || (segments[0] & 0xffc0) == 0xfe80
                || (segments[0] & 0xffc0) == 0xfec0
                || segments[0] == 0x2002
                || (segments[0] == 0x0064 && segments[1] == 0xff9b && segments[2] == 0x0001))
        }
    }
}

fn nat64_embedded_v4(addr: Ipv6Addr) -> Option<Ipv4Addr> {
    let segments = addr.segments();
    if segments[0] == 0x0064 && segments[1] == 0xff9b && segments[2..6] == [0, 0, 0, 0] {
        let [_, _, _, _, _, _, hi, lo] = segments;
        return Some(Ipv4Addr::new(
            (hi >> 8) as u8,
            hi as u8,
            (lo >> 8) as u8,
            lo as u8,
        ));
    }
    None
}

fn is_non_link_local_v4(addr: Ipv4Addr) -> bool {
    !(addr.is_link_local()
        || addr == ALIBABA_IMDS_V4
        || addr.is_unspecified()
        || addr.is_multicast()
        || addr.is_broadcast()
        || addr.octets()[0] == 0)
}

/// Return the IPv4 address an IPv4-mapped or -compatible IPv6 address carries.
fn embedded_v4(addr: Ipv6Addr) -> Option<Ipv4Addr> {
    if let Some(v4) = addr.to_ipv4_mapped() {
        return Some(v4);
    }
    let segments = addr.segments();
    if segments[..6].iter().all(|s| *s == 0) && !addr.is_loopback() && !addr.is_unspecified() {
        let [_, _, _, _, _, _, hi, lo] = segments;
        return Some(Ipv4Addr::new(
            (hi >> 8) as u8,
            hi as u8,
            (lo >> 8) as u8,
            lo as u8,
        ));
    }
    None
}

fn is_public_v4(addr: Ipv4Addr) -> bool {
    let [a, b, c, _] = addr.octets();
    !(addr.is_loopback()
        || addr.is_private()
        || addr.is_link_local()
        || addr.is_unspecified()
        || addr.is_multicast()
        || addr.is_broadcast()
        || addr.is_documentation()
        || a == 0
        || (a == 100 && (64..128).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 198 && (b == 18 || b == 19))
        || a >= 240)
}

fn is_public_v6(addr: Ipv6Addr) -> bool {
    if let Some(v4) = embedded_v4(addr) {
        return is_public_v4(v4);
    }
    let segments = addr.segments();
    !(addr.is_loopback()
        || addr.is_unspecified()
        || addr.is_multicast()
        || (segments[0] & 0xfe00) == 0xfc00
        || (segments[0] & 0xffc0) == 0xfe80
        || (segments[0] & 0xffc0) == 0xfec0
        || (segments[0] == 0x0100 && segments[1] == 0 && segments[2] == 0 && segments[3] == 0)
        || (segments[0] == 0x2001 && segments[1] == 0x0000)
        || (segments[0] == 0x2001 && segments[1] == 0x0002 && segments[2] == 0)
        || (segments[0] == 0x2001 && (segments[1] & 0xfff0) == 0x0010)
        || (segments[0] == 0x2001 && (segments[1] & 0xfff0) == 0x0020)
        || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        || segments[0] == 0x2002
        || (segments[0] == 0x0064 && segments[1] == 0xff9b))
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use super::{is_non_link_local, is_public};
    use crate::outbound::testing::{Step, serve};
    use crate::outbound::{
        AddressPolicy, OutboundClient, OutboundClientConfig, OutboundError, OutboundRequest,
    };

    #[test]
    fn is_public_table() {
        let cases = [
            ("8.8.8.8", true),
            ("1.1.1.1", true),
            ("127.0.0.1", false),
            ("10.0.0.5", false),
            ("172.16.3.4", false),
            ("192.168.1.1", false),
            ("169.254.169.254", false),
            ("100.64.0.1", false),
            ("100.127.255.255", false),
            ("100.128.0.1", true),
            ("0.0.0.0", false),
            ("224.0.0.1", false),
            ("255.255.255.255", false),
            ("192.0.2.1", false),
            ("198.51.100.1", false),
            ("203.0.113.1", false),
            ("198.18.0.1", false),
            ("2606:4700:4700::1111", true),
            ("::1", false),
            ("::", false),
            ("fc00::1", false),
            ("fd12:3456::1", false),
            ("fe80::1", false),
            ("2001:db8::1", false),
            ("::ffff:127.0.0.1", false),
            ("::ffff:10.1.2.3", false),
            ("::ffff:8.8.8.8", true),
            ("ff02::1", false),
            ("fec0::1", false),
            ("feff::1", false),
            ("0100::1", false),
            ("2001:2::1", false),
            ("2001:10::1", false),
            ("2001:1f::1", false),
            ("2001:20::1", false),
            ("2001:2f::1", false),
            ("2002::1", false),
            ("2002:7f00:1::1", false),
            ("2001::1", false),
            ("64:ff9b::8.8.8.8", false),
            ("fd00:ec2::254", false),
        ];
        for (text, expected) in cases {
            let addr: IpAddr = text.parse().expect("address");
            assert_eq!(is_public(addr), expected, "{text}");
        }
    }

    #[test]
    fn is_non_link_local_table() {
        let cases = [
            ("8.8.8.8", true),
            ("127.0.0.1", true),
            ("10.0.0.5", true),
            ("172.16.3.4", true),
            ("192.168.1.1", true),
            ("100.64.0.1", true),
            ("169.254.169.254", false),
            ("169.254.0.1", false),
            ("0.0.0.0", false),
            ("0.1.2.3", false),
            ("224.0.0.1", false),
            ("239.255.255.250", false),
            ("255.255.255.255", false),
            ("::1", true),
            ("fd12:3456::1", true),
            ("2606:4700:4700::1111", true),
            ("::", false),
            ("fe80::1", false),
            ("febf::1", false),
            ("ff02::1", false),
            ("::ffff:169.254.169.254", false),
            ("::ffff:10.1.2.3", true),
            ("::169.254.169.254", false),
            ("64:ff9b::169.254.169.254", false),
            ("64:ff9b::8.8.8.8", true),
            ("64:ff9b:1::169.254.169.254", false),
            ("2002::1", false),
            ("2002:a9fe:a9fe::1", false),
            ("fec0::1", false),
            ("100.100.100.200", false),
            ("::ffff:100.100.100.200", false),
            ("fd00:ec2::254", false),
        ];
        for (text, expected) in cases {
            let addr: IpAddr = text.parse().expect("address");
            assert_eq!(is_non_link_local(addr), expected, "{text}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn public_policy_rejects_loopback_literal_and_resolved() {
        let addr = serve(vec![Step::Respond(
            b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n".to_vec(),
        )])
        .await;
        let client = OutboundClient::new(OutboundClientConfig {
            address_policy: AddressPolicy::Public,
            trust_env: false,
            ..OutboundClientConfig::default()
        })
        .expect("client");
        let literal = client
            .request(OutboundRequest::get(format!("http://{addr}/")))
            .await;
        assert!(matches!(literal, Err(OutboundError::AddressDenied(_))));
        let literal_private = client
            .request(OutboundRequest::get("http://10.0.0.5/".to_string()))
            .await;
        assert!(matches!(
            literal_private,
            Err(OutboundError::AddressDenied(_))
        ));
        let resolved = client
            .request(OutboundRequest::get(format!(
                "http://localhost:{}/",
                addr.port()
            )))
            .await;
        assert!(
            matches!(resolved, Err(OutboundError::AddressDenied(_))),
            "{resolved:?}"
        );
    }
}
