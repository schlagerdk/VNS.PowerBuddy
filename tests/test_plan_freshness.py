from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta

import pytest

from powerbuddy import config, main
from powerbuddy.config import settings
from powerbuddy.models import PlanAction, PricePoint
from powerbuddy.services.planner import DayPlanner, PlannerInput
from powerbuddy.services.scheduler import PowerBuddyScheduler

pytestmark = pytest.mark.usefixtures("isolated_forecasts")

# A winter day whose evening peak is worth saving the battery for
KR = [
	1.95, 1.93, 1.92, 1.92, 1.91, 2.00, 2.46, 2.64, 2.74, 2.73, 2.72, 2.69,
	2.64, 2.78, 2.80, 2.82, 2.81, 3.61, 3.60, 3.55, 3.37, 2.40, 2.29, 2.21,
]


def _day() -> date:
	return date.today() + timedelta(days=1)


def _prices(day: date) -> list[PricePoint]:
	midnight = datetime.combine(day, datetime.min.time())
	return [
		PricePoint(
			timestamp=midnight + timedelta(hours=hour), area="DK2", price_ore_per_kwh=kr * 100.0,
			currency="DKK", source="elprisenligenu",
		)
		for hour, kr in enumerate(KR)
	]


def _copy(original: PlanAction, **changes) -> PlanAction:
	fields = {
		name: getattr(original, name)
		for name in (
			"date_key", "start_time", "end_time", "action", "charge_power_w", "target_soc", "reason",
			"is_manual_override",
		)
	}
	fields.update(changes)
	return PlanAction(**fields)


@pytest.fixture
def freshness(monkeypatch):
	monkeypatch.setattr(settings, "replan_min_saving_ore", 50.0)
	day = _day()
	prices = _prices(day)
	scheduler = PowerBuddyScheduler.__new__(PowerBuddyScheduler)
	scheduler.planner = DayPlanner()
	stored: list[PlanAction] = []
	replanned: list[date] = []

	async def planner_input(day, prices, soc, planning_start, now_local):
		return PlannerInput(day=day, price_points=prices, start_soc=soc, tariff_ore_per_hour=[0.0] * 24)

	async def start_soc(day):
		return 5.0

	async def plan_and_simulate(day, prices, soc, lock_hours=0):
		replanned.append(day)

	monkeypatch.setattr(scheduler, "_planner_input", planner_input)
	monkeypatch.setattr(scheduler, "_resolve_start_soc_for_day", start_soc)
	monkeypatch.setattr(scheduler, "_plan_and_simulate", plan_and_simulate)
	monkeypatch.setattr("powerbuddy.services.scheduler.PriceRepository.get_by_day", lambda day, area: prices)
	monkeypatch.setattr("powerbuddy.services.scheduler.PlanRepository.get_plan", lambda key: list(stored))
	fresh = scheduler.planner.plan(PlannerInput(day=day, price_points=prices, start_soc=5.0, tariff_ore_per_hour=[0.0] * 24))
	return scheduler, day, fresh, stored, replanned


def test_a_plan_made_on_older_data_is_made_again_when_a_fresh_plan_saves_enough(freshness):
	scheduler, day, fresh, stored, replanned = freshness
	# The plan of the afternoon: the battery left to run out before the evening peak
	stored.extend(_copy(action, action="auto") if action.action == "hold" else action for action in fresh)
	assert any(action.action == "hold" for action in fresh)

	assert asyncio.run(scheduler.replan_if_stale(day)) is True
	assert replanned == [day]


def test_a_plan_as_good_as_a_fresh_one_is_kept(freshness):
	scheduler, day, fresh, stored, replanned = freshness
	stored.extend(fresh)

	assert asyncio.run(scheduler.replan_if_stale(day)) is False
	assert replanned == []


def test_a_plan_with_a_manual_override_is_never_made_again(freshness):
	scheduler, day, fresh, stored, replanned = freshness
	stored.extend(_copy(action, action="auto") if action.action == "hold" else action for action in fresh)
	stored[12] = _copy(stored[12], is_manual_override=True)

	assert asyncio.run(scheduler.replan_if_stale(day)) is False
	assert replanned == []


def test_the_last_battery_capacity_is_used_until_the_inverter_is_read_again(monkeypatch):
	monkeypatch.setattr(config, "_detected_battery_capacity_kwh", None)
	saved = {"battery_capacity_kwh": 33.18}
	monkeypatch.setattr(main.AppSettingsRepository, "get_float", staticmethod(lambda key: saved.get(key)))
	monkeypatch.setattr(main.scheduler, "planner", DayPlanner())

	assert settings.battery_capacity_kwh == pytest.approx(13.8)
	main._restore_battery_capacity()

	assert settings.battery_capacity_kwh == pytest.approx(33.18)
	assert main.scheduler.planner.capacity_kwh == pytest.approx(33.18)


def test_a_detected_battery_capacity_is_kept_for_the_next_start(monkeypatch):
	monkeypatch.setattr(config, "_detected_battery_capacity_kwh", None)
	monkeypatch.setattr(main, "_battery_capacity_last_discovery_monotonic", 0.0)
	saved: dict[str, float] = {}
	monkeypatch.setattr(main.AppSettingsRepository, "get_float", staticmethod(lambda key: saved.get(key)))
	monkeypatch.setattr(main.AppSettingsRepository, "set_float", staticmethod(lambda key, value: saved.__setitem__(key, value)))
	monkeypatch.setattr(main.scheduler, "planner", DayPlanner())

	class Inverter:
		async def get_battery_capacity_kwh(self):
			return 33.18

	monkeypatch.setattr(main, "get_inverter_client", lambda: Inverter())
	asyncio.run(main._discover_battery_capacity())

	assert saved == {"battery_capacity_kwh": pytest.approx(33.18)}
