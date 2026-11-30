from __future__ import annotations

import re
from datetime import datetime

from powerbuddy.main import _dashboard_apply_plan_state
from powerbuddy.schemas import PlanActionOut, PriceOut


class FixedDashboardDateTime(datetime):
	@classmethod
	def now(cls, tz=None):
		return datetime(2026, 11, 30, 14, 20, tzinfo=tz)


def _price(hour: int) -> PriceOut:
	return PriceOut(
		timestamp=datetime(2026, 11, 30, hour, 0, 0),
		area="DK2",
		price_ore_per_kwh=200.0 + hour,
		spot_price_ore_per_kwh=200.0 + hour,
		price_without_fees_ore_per_kwh=200.0 + hour,
		price_with_fees_ore_per_kwh=200.0 + hour,
		currency="DKK",
		source="elprisenligenu",
	)


def _action(action_id: int, hour: int, action: str, manual: bool) -> PlanActionOut:
	return PlanActionOut(
		id=action_id,
		date_key="2026-11-30",
		start_time=datetime(2026, 11, 30, hour, 0, 0),
		end_time=datetime(2026, 11, 30, hour + 1, 0, 0),
		action=action,
		charge_power_w=None,
		target_soc=None,
		reason="",
		is_manual_override=manual,
	)


def test_planned_actions_are_striped_but_only_manual_overrides_are_user_set(monkeypatch):
	monkeypatch.setattr("powerbuddy.main.datetime", FixedDashboardDateTime)
	actions = [
		_action(1, 14, "auto", False),
		_action(2, 15, "charge", False),
		_action(3, 16, "hold", True),
	]
	rendered = _dashboard_apply_plan_state('<div class="chart-bars"></div>', actions, [_price(14), _price(15), _price(16)])

	classes = {
		start: wrapper.split()
		for wrapper, start in re.findall(r'<div class="(bar-wrapper[^"]*)"[^>]*data-start-time="([^"]+)"', rendered)
	}
	assert "is-manual-action" not in classes["2026-11-30T14.00.00"]
	assert "is-manual-action" in classes["2026-11-30T15.00.00"]
	assert "is-manual-action" in classes["2026-11-30T16.00.00"]
	assert "is-user-set" not in classes["2026-11-30T14.00.00"]
	assert "is-user-set" not in classes["2026-11-30T15.00.00"]
	assert "is-user-set" in classes["2026-11-30T16.00.00"]
