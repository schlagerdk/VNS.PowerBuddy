from __future__ import annotations

import ipaddress

from fastapi import Request

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address

_INTERNAL_NETWORKS = tuple(
	ipaddress.ip_network(network)
	for network in (
		"127.0.0.0/8",
		"10.0.0.0/8",
		"172.16.0.0/12",
		"192.168.0.0/16",
		"169.254.0.0/16",
		"::1/128",
		"fc00::/7",
		"fe80::/10",
	)
)

# https://www.cloudflare.com/ips/
_CLOUDFLARE_NETWORKS = tuple(
	ipaddress.ip_network(network)
	for network in (
		"173.245.48.0/20",
		"103.21.244.0/22",
		"103.22.200.0/22",
		"103.31.4.0/22",
		"141.101.64.0/18",
		"108.162.192.0/18",
		"190.93.240.0/20",
		"188.114.96.0/20",
		"197.234.240.0/22",
		"198.41.128.0/17",
		"162.158.0.0/15",
		"104.16.0.0/13",
		"104.24.0.0/14",
		"172.64.0.0/13",
		"131.0.72.0/22",
		"2400:cb00::/32",
		"2606:4700::/32",
		"2803:f800::/32",
		"2405:b500::/32",
		"2405:8100::/32",
		"2a06:98c0::/29",
		"2c0f:f248::/32",
	)
)


def _parse(value: str) -> IPAddress | None:
	"""Parse an address, with or without a port, and unwrap IPv4-mapped IPv6."""
	text = value.strip()
	if text.startswith("["):
		text = text[1:].split("]", 1)[0]
	elif text.count(":") == 1:
		text = text.split(":", 1)[0]

	try:
		ip = ipaddress.ip_address(text)
	except ValueError:
		return None

	if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
		return ip.ipv4_mapped
	return ip


def visitor_ip(request: Request) -> str:
	"""Return the visitor's own address, seen through internal proxies and Cloudflare.

	A header is only believed when the hop that sent it is known: X-Forwarded-For is read from the right, and only
	past internal addresses, and CF-Connecting-IP only counts when the request came from Cloudflare.
	"""
	ip = _parse(request.client.host) if request.client else None
	if ip is None:
		return ""

	forwarded = [part for part in ",".join(request.headers.getlist("x-forwarded-for")).split(",") if part.strip()]
	for part in reversed(forwarded):
		if not any(ip in network for network in _INTERNAL_NETWORKS):
			break
		hop = _parse(part)
		if hop is None:
			break
		ip = hop

	if any(ip in network for network in _CLOUDFLARE_NETWORKS):
		ip = _parse(request.headers.get("cf-connecting-ip", "")) or ip

	return str(ip)
