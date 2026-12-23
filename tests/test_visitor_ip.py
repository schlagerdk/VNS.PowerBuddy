from __future__ import annotations

import pytest
from fastapi import Request

from powerbuddy import main
from powerbuddy.config import settings
from powerbuddy.visitor_ip import visitor_ip

CLOUDFLARE = "172.68.0.10"
VISITOR = "203.0.113.7"


def _request(client: str | None, *headers: tuple[str, str]) -> Request:
	return Request(
		{
			"type": "http",
			"client": (client, 0) if client else None,
			"headers": [(name.lower().encode(), value.encode()) for name, value in headers],
		}
	)


@pytest.mark.parametrize(
	("client", "headers", "expected"),
	[
		# uvicorn has already resolved X-Forwarded-For from the local proxy
		(CLOUDFLARE, [("X-Forwarded-For", f"{VISITOR}, {CLOUDFLARE}"), ("CF-Connecting-IP", VISITOR)], VISITOR),
		("127.0.0.1", [("X-Forwarded-For", f"{VISITOR}, {CLOUDFLARE}"), ("CF-Connecting-IP", VISITOR)], VISITOR),
		("192.168.1.2", [("X-Forwarded-For", f"{VISITOR}, {CLOUDFLARE}"), ("CF-Connecting-IP", VISITOR)], VISITOR),
		("2606:4700::1", [("CF-Connecting-IP", "2001:db8::7")], "2001:db8::7"),
		# no Cloudflare in front
		("192.168.1.50", [], "192.168.1.50"),
		("::ffff:192.168.1.50", [], "192.168.1.50"),
		("127.0.0.1", [("X-Forwarded-For", f"{VISITOR}:4711")], VISITOR),
		("127.0.0.1", [("X-Forwarded-For", "10.0.0.9"), ("X-Forwarded-For", VISITOR)], VISITOR),
		# headers a visitor made up
		(VISITOR, [("CF-Connecting-IP", "127.0.0.1")], VISITOR),
		(VISITOR, [("X-Forwarded-For", "127.0.0.1")], VISITOR),
		("127.0.0.1", [("X-Forwarded-For", f"127.0.0.1, {VISITOR}")], VISITOR),
		("127.0.0.1", [("X-Forwarded-For", "nonsense")], "127.0.0.1"),
		(CLOUDFLARE, [("CF-Connecting-IP", "nonsense")], CLOUDFLARE),
		(CLOUDFLARE, [], CLOUDFLARE),
		(None, [("X-Forwarded-For", "127.0.0.1")], ""),
	],
)
def test_visitor_ip(client, headers, expected):
	assert visitor_ip(_request(client, *headers)) == expected


def test_forged_forwarded_for_through_cloudflare_is_not_trusted(monkeypatch):
	monkeypatch.setattr(settings, "dashboard_trusted_ips", "127.0.0.1")
	request = _request(
		CLOUDFLARE,
		("X-Forwarded-For", f"127.0.0.1, {VISITOR}, {CLOUDFLARE}"),
		("CF-Connecting-IP", VISITOR),
	)
	assert not main._dashboard_is_authorized(request)


def test_login_follows_the_phone_from_wifi_to_mobile_data(monkeypatch):
	monkeypatch.setattr(settings, "dashboard_secret", "test-secret")
	monkeypatch.setattr(settings, "dashboard_trusted_ips", "")
	cookie = ("Cookie", f"{settings.dashboard_session_cookie}={main._dashboard_encode_token()}")

	assert main._dashboard_is_authorized(_request("172.68.0.99", cookie, ("CF-Connecting-IP", VISITOR)))
	assert main._dashboard_is_authorized(_request("172.68.0.99", cookie, ("CF-Connecting-IP", "203.0.113.8")))
	assert not main._dashboard_is_authorized(_request("172.68.0.99", ("CF-Connecting-IP", "203.0.113.8")))


def test_changed_or_expired_login_is_refused(monkeypatch):
	monkeypatch.setattr(settings, "dashboard_secret", "test-secret")
	token = main._dashboard_encode_token()
	assert main._dashboard_decode_token(token)
	assert not main._dashboard_decode_token(("A" if token[0] != "A" else "B") + token[1:])

	later = main.time.time() + settings.dashboard_session_ttl_seconds + 5
	monkeypatch.setattr(main.time, "time", lambda: later)
	assert not main._dashboard_decode_token(token)
