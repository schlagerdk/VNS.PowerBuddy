from __future__ import annotations

import asyncio
import ipaddress
import logging
import re
import socket
import time

import httpx

logger = logging.getLogger(__name__)

# Answers with the caller's own public address, asked over IPv4 and IPv6 separately
_TRACE_URLS = {
	4: "https://1.1.1.1/cdn-cgi/trace",
	6: "https://[2606:4700:4700::1111]/cdn-cgi/trace",
}
_REFRESH_SECONDS = 300.0
# An address that can no longer be confirmed may have gone to someone else
_MAX_AGE_SECONDS = 1800.0


class HomeNetwork:
	"""Knows the network this server is on: its local address, and the public one its router shares."""

	def __init__(self) -> None:
		self._public: dict[int, tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, float]] = {}
		self._local: ipaddress.IPv4Network | None = None

	def contains(self, ip_text: str) -> bool:
		try:
			ip = ipaddress.ip_address(ip_text)
		except ValueError:
			return False

		if self._local is not None and ip in self._local:
			return True

		public = self._public.get(ip.version)
		return public is not None and time.monotonic() - public[1] <= _MAX_AGE_SECONDS and ip in public[0]

	def set_public(self, ip_text: str) -> None:
		ip = ipaddress.ip_address(ip_text)
		if not ip.is_global:
			return

		# Every device has its own IPv6 address, and the network has the first 64 bits in common
		network = ipaddress.ip_network((ip, 32 if ip.version == 4 else 64), strict=False)
		previous = self._public.get(ip.version)
		if previous is None or previous[0] != network:
			logger.info("This network's public IPv%d address was found or has changed", ip.version)
		self._public[ip.version] = (network, time.monotonic())

	def set_local(self, ip_text: str) -> None:
		ip = ipaddress.ip_address(ip_text)
		is_lan = isinstance(ip, ipaddress.IPv4Address) and ip.is_private and not ip.is_loopback
		self._local = ipaddress.IPv4Network((ip, 24), strict=False) if is_lan else None

	async def refresh(self) -> None:
		try:
			# Connecting a UDP socket sends nothing: it only picks the address used to reach the outside
			with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
				probe.connect(("1.1.1.1", 53))
				self.set_local(probe.getsockname()[0])
		except OSError:
			self._local = None

		async with httpx.AsyncClient(timeout=5.0, trust_env=False) as client:
			for version, url in _TRACE_URLS.items():
				try:
					response = await client.get(url)
					response.raise_for_status()
					match = re.search(r"^ip=(\S+)$", response.text, re.M)
					if match and ipaddress.ip_address(match.group(1)).version == version:
						self.set_public(match.group(1))
				except (httpx.HTTPError, ValueError) as exc:
					# Most networks lack one of the two, so this is not worth a warning
					logger.debug("Could not look up the public IPv%d address: %s", version, exc)

	async def run(self) -> None:
		while True:
			try:
				await self.refresh()
			except Exception:
				logger.exception("Looking up this server's network failed")
			await asyncio.sleep(_REFRESH_SECONDS)


home_network = HomeNetwork()
