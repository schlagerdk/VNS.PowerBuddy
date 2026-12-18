from __future__ import annotations

import pytest
from fastapi import Request

from powerbuddy import main
from powerbuddy.config import settings
from powerbuddy.services import home_network as module
from powerbuddy.services.home_network import HomeNetwork

CLOUDFLARE = "172.68.0.10"
HOME = "8.8.4.4"


def _request(client: str, *headers: tuple[str, str]) -> Request:
	return Request(
		{
			"type": "http",
			"client": (client, 0),
			"headers": [(name.lower().encode(), value.encode()) for name, value in headers],
		}
	)


@pytest.fixture
def network(monkeypatch):
	network = HomeNetwork()
	network.set_public(HOME)
	network.set_local("192.168.1.10")
	monkeypatch.setattr(main, "home_network", network)
	monkeypatch.setattr(settings, "dashboard_trusted_ips", "")
	monkeypatch.setattr(settings, "dashboard_trust_same_network", True)
	monkeypatch.setattr(settings, "modbus_host", "192.168.1.20")
	return network


def test_visitor_at_home_is_logged_in_through_cloudflare(network):
	request = _request(CLOUDFLARE, ("CF-Connecting-IP", HOME))
	assert main._dashboard_is_authorized(request)
	assert main._dashboard_resolve_battery_link(authorized=True, request=request) == "https://192.168.1.20"


def test_visitor_on_the_local_network_is_logged_in(network):
	assert main._dashboard_is_authorized(_request("192.168.1.50"))
	assert not main._dashboard_is_authorized(_request("192.168.2.50"))


def test_visitor_elsewhere_is_not_logged_in(network):
	request = _request(CLOUDFLARE, ("X-Forwarded-For", f"{HOME}, 8.8.8.8, {CLOUDFLARE}"), ("CF-Connecting-IP", "8.8.8.8"))
	assert not main._dashboard_is_authorized(request)
	assert not main._dashboard_is_authorized(_request("8.8.8.8", ("CF-Connecting-IP", HOME)))


def test_same_network_is_not_trusted_unless_turned_on(network, monkeypatch):
	monkeypatch.setattr(settings, "dashboard_trust_same_network", False)
	assert not main._dashboard_is_authorized(_request(CLOUDFLARE, ("CF-Connecting-IP", HOME)))
	assert not main._dashboard_is_authorized(_request("192.168.1.50"))


def test_public_address_that_is_no_longer_confirmed_expires(network, monkeypatch):
	later = module.time.monotonic() + module._MAX_AGE_SECONDS + 1
	monkeypatch.setattr(module.time, "monotonic", lambda: later)
	assert not network.contains(HOME)


def test_new_public_address_replaces_the_old(network):
	network.set_public("8.8.8.8")
	assert network.contains("8.8.8.8")
	assert not network.contains(HOME)


def test_ipv6_goes_by_the_network(network):
	network.set_public("2001:4860:4860:1::1")
	assert network.contains("2001:4860:4860:1:abcd::2")
	assert not network.contains("2001:4860:4860:2::1")


def test_server_with_a_public_address_has_no_local_network():
	network = HomeNetwork()
	network.set_local("8.8.8.8")
	assert not network.contains("8.8.8.9")
