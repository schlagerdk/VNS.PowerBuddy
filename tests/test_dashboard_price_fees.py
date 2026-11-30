from __future__ import annotations

from datetime import datetime

from powerbuddy.main import _dashboard_apply_plan_state
from powerbuddy.schemas import PriceOut


class FixedDashboardDateTime(datetime):
	@classmethod
	def now(cls, tz=None):
		return datetime(2026, 11, 30, 14, 0, tzinfo=tz)


def _prices() -> list[PriceOut]:
	return [
		PriceOut(
			timestamp=datetime(2026, 11, 30, 14, 0, 0),
			area="DK2",
			price_ore_per_kwh=228.088,
			spot_price_ore_per_kwh=228.088,
			price_without_fees_ore_per_kwh=300.11,
			price_with_fees_ore_per_kwh=355.30,
			currency="DKK",
			source="elprisenligenu",
		),
		PriceOut(
			timestamp=datetime(2026, 11, 30, 17, 0, 0),
			area="DK2",
			price_ore_per_kwh=247.844,
			spot_price_ore_per_kwh=247.844,
			price_without_fees_ore_per_kwh=324.81,
			price_with_fees_ore_per_kwh=459.63,
			currency="DKK",
			source="elprisenligenu",
		),
	]


def _render(monkeypatch, with_fees: bool) -> str:
	monkeypatch.setattr("powerbuddy.main.datetime", FixedDashboardDateTime)
	monkeypatch.setattr("powerbuddy.main.settings.show_price_with_fees", with_fees)
	html = '<div class="hero-price">0 kr</div><div class="chart-bars"></div>'
	return _dashboard_apply_plan_state(html, [], _prices())


def test_dashboard_shows_prices_with_transport_and_fees_by_default(monkeypatch):
	rendered = _render(monkeypatch, True)
	assert 'data-price="355.3000"' in rendered
	assert 'data-price="459.6300"' in rendered
	assert '<div class="hero-price">3,55 kr</div>' in rendered


def test_dashboard_can_show_prices_without_transport_and_fees(monkeypatch):
	rendered = _render(monkeypatch, False)
	assert 'data-price="300.1100"' in rendered
	assert 'data-price="324.8100"' in rendered
	assert '<div class="hero-price">3,00 kr</div>' in rendered
	assert 'data-price="355.3000"' not in rendered
