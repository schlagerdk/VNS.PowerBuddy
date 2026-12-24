from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import hashlib
import hmac
import json
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient
from pydantic import SecretStr
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from websockets.asyncio.server import serve

from powerbuddy import main
from powerbuddy.config import settings
from powerbuddy.database import Base
from powerbuddy.services import charger
from powerbuddy.services.charger_advice import BatteryOutlook, HourOutlook, advise
from powerbuddy.services.wattpilot_link import WattpilotError, WattpilotLink, auth_response, check_login, hash_password

HOUR = 3600.0


class FakeLink:
	"""A charger that does as it is told, with the settings the controller writes."""

	def __init__(self, **status) -> None:
		self.connected, self.error = True, None
		self.status = {"car": 3, "frc": 0, "lmo": 4, "trx": None, "acs": 0, "c0i": True, "c0n": "Car", "c1i": True, "c1n": ""}
		self.status.update(status)
		self.writes: list[tuple[str, object]] = []

	async def set_value(self, key, value) -> None:
		self.writes.append((key, value))
		self.status[key] = value


@pytest.fixture
def setup(monkeypatch, tmp_path):
	engine = create_engine(f"sqlite:///{tmp_path / 'test.db'}")
	Base.metadata.create_all(engine)
	monkeypatch.setattr(charger, "SessionLocal", sessionmaker(bind=engine, expire_on_commit=False))
	monkeypatch.setattr(settings, "wattpilot_host", "charger.example.com")
	monkeypatch.setattr(settings, "wattpilot_password", SecretStr("secret"))
	link = FakeLink()
	monkeypatch.setattr(charger, "link", link)
	monkeypatch.setattr(charger, "controller", charger.ChargerController(link))
	return link, charger.controller


def _window(hours_ahead: float = 2, length: float = 6):
	start = datetime.now(ZoneInfo("Europe/Copenhagen")).replace(microsecond=0) + timedelta(hours=hours_ahead)
	return start, start + timedelta(hours=length)


def test_window_is_used_once_when_the_car_stays_plugged_in(setup):
	link, controller = setup
	start, end = _window()

	async def scenario():
		await controller.schedule(start, end, charger.MODE_STANDARD, 1)
		assert link.status["frc"] == charger.FORCE_OFF
		assert charger.overview()["charger_state"] == "scheduled"
		assert (charger.overview()["charger_charge_mode"], charger.overview()["charger_chip"]) == ("standard", 1)

		await controller.tick(start.timestamp() - 1)
		assert link.status["frc"] == charger.FORCE_OFF

		await controller.tick(start.timestamp())
		assert (link.status["frc"], link.status["lmo"], link.status["trx"]) == (charger.FORCE_ON, 3, 1)

		link.status["car"] = charger.CAR_COMPLETE
		await controller.tick(end.timestamp())
		assert (link.status["frc"], link.status["lmo"]) == (charger.FORCE_OFF, 4)

		# The same hours the next night, and the one after
		for day in (1, 2):
			await controller.tick(start.timestamp() + day * 24 * HOUR + 60)
			assert link.status["frc"] == charger.FORCE_OFF
		assert charger.overview()["charger_state"] == "expired"

	asyncio.run(scenario())


def test_eco_with_a_price_limit_charges_only_in_the_hours_under_it(setup):
	link, controller = setup
	start = datetime.now(ZoneInfo("Europe/Copenhagen")).replace(minute=0, second=0, microsecond=0)
	end = start + timedelta(hours=3)
	first = start.timestamp()
	prices = {first: 1.80, first + HOUR: 2.40}

	async def price_at(moment):
		return prices.get(moment - moment % HOUR)

	controller.price_at = price_at

	async def scenario():
		await controller.schedule(start, end, charger.MODE_ECO, 1, 2.0)
		assert link.status["frc"] == charger.FORCE_ON
		assert charger.overview()["charger_max_price"] == 2.0

		await controller.tick(first + HOUR + 1)
		assert link.status["frc"] == charger.FORCE_OFF
		assert charger.overview(first + HOUR + 1)["charger_state"] == "price_wait"

		# An hour whose price is not known does not keep the car from charging
		await controller.tick(first + 2 * HOUR + 1)
		assert link.status["frc"] == charger.FORCE_ON
	asyncio.run(scenario())


def test_only_eco_takes_a_price_limit(setup):
	assert charger.parse_command({"mode": "eco", "chip": 1, "max_price": 1.955}) == (charger.MODE_ECO, 1, 1.96)
	assert charger.parse_command({"mode": "standard", "chip": 1, "max_price": 2}) == (charger.MODE_STANDARD, 1, None)
	for wrong in (0, -1, 25, "2", True):
		with pytest.raises(ValueError, match="invalid_price"):
			charger.parse_command({"mode": "eco", "chip": 1, "max_price": wrong})


def test_a_plan_that_repeats_moves_on_to_its_next_day(setup):
	link, controller = setup
	start, end = _window()
	# This weekday and the one two days later
	days = [start.weekday(), (start.weekday() + 2) % 7]

	async def scenario():
		await controller.schedule(start, end, charger.MODE_STANDARD, 1, None, charger.parse_repeat({"repeat": days}))
		assert charger.overview()["charger_repeat_days"] == sorted(days)
		await controller.tick(start.timestamp())
		assert link.status["frc"] == charger.FORCE_ON

		await controller.tick(end.timestamp())
		control = controller.load()
		assert control.mode == "scheduled" and link.status["frc"] == charger.FORCE_OFF
		following = start + timedelta(days=2)
		assert control.start_epoch == following.timestamp()
		assert control.end_epoch == (end + timedelta(days=2)).timestamp()

	asyncio.run(scenario())


def test_stopping_a_plan_that_repeats_skips_to_its_next_window(setup, monkeypatch):
	link, controller = setup
	start, end = _window(hours_ahead=-1, length=3)

	async def scenario():
		await controller.schedule(start, end, charger.MODE_STANDARD, 1, None, charger.parse_repeat({"repeat": list(range(7))}))
		assert link.status["frc"] == charger.FORCE_ON
		await controller.stop()
		control = controller.load()
		assert control.mode == "scheduled" and control.start_epoch == (start + timedelta(days=1)).timestamp()
		assert link.status["frc"] == charger.FORCE_OFF

	asyncio.run(scenario())


def test_a_plan_that_repeats_needs_a_day_and_at_most_a_day(setup):
	for wrong in ([], [7], ["1"], "0", [True]):
		with pytest.raises(ValueError, match="invalid_repeat"):
			charger.parse_repeat({"repeat": wrong})
	assert charger.parse_repeat({}) is None
	start, end = _window(length=25)
	with pytest.raises(ValueError, match="invalid_repeat"):
		asyncio.run(charger.controller.schedule(start, end, charger.MODE_STANDARD, 1, None, 1))


def test_a_full_car_is_done_after_the_window_too(setup):
	link, controller = setup
	start, end = _window()

	async def scenario():
		await controller.schedule(start, end, charger.MODE_STANDARD, 1)
		await controller.tick(start.timestamp())
		link.status["car"] = charger.CAR_CHARGING
		await controller.tick(start.timestamp() + 60)
		link.status["car"] = charger.CAR_COMPLETE
		await controller.tick(end.timestamp() - 60)
		await controller.tick(end.timestamp())
		assert link.status["frc"] == charger.FORCE_OFF
		assert charger.overview()["charger_state"] == "complete"
		link.status["car"] = charger.CAR_IDLE
		await controller.tick(end.timestamp() + 5)
		await controller.tick(end.timestamp() + 70)
		assert controller.load().mode == "normal"

	asyncio.run(scenario())


def test_a_car_stopped_by_the_end_of_the_window_is_not_done(setup):
	link, controller = setup
	start, end = _window()

	async def scenario():
		await controller.schedule(start, end, charger.MODE_STANDARD, 1)
		await controller.tick(start.timestamp())
		link.status["car"] = charger.CAR_CHARGING
		await controller.tick(end.timestamp() - 60)
		await controller.tick(end.timestamp())
		# The charger calls a charging it was told to stop complete as well
		link.status["car"] = charger.CAR_COMPLETE
		await controller.tick(end.timestamp() + 5)
		assert charger.overview()["charger_state"] == "expired"

	asyncio.run(scenario())


def test_a_refused_end_of_the_session_is_not_asked_for_every_minute(setup):
	link, controller = setup
	link.status.update(acs=charger.ACCESS_AUTH, trx=1)
	asked = []

	async def refuse(key, value):
		if key == "trx":
			asked.append(value)
			raise WattpilotError("rejected")
		link.status[key] = value

	link.set_value = refuse

	async def scenario():
		await controller.stop()
		now = datetime.now().timestamp()
		for minute in range(1, 50):
			await controller.tick(now + minute * 60)
		assert len(asked) == 1

	asyncio.run(scenario())


def test_unplugging_after_the_window_gives_the_charger_its_own_rules_back(setup):
	link, controller = setup
	start, end = _window()

	async def scenario():
		await controller.schedule(start, end, charger.MODE_STANDARD, 0)
		await controller.tick(start.timestamp())
		now = end.timestamp()
		await controller.tick(now)
		link.status["car"] = charger.CAR_IDLE
		await controller.tick(now + 5)
		await controller.tick(now + 30)
		assert link.status["frc"] == charger.FORCE_OFF
		await controller.tick(now + 70)
		assert link.status["frc"] == charger.FORCE_NEUTRAL
		assert controller.load().mode == "normal"

	asyncio.run(scenario())


def test_window_survives_a_restart_and_a_charger_that_is_away_at_the_end(setup):
	link, controller = setup
	start, end = _window()

	async def scenario():
		await controller.schedule(start, end, charger.MODE_STANDARD, 1)
		restarted = charger.ChargerController(link)
		await restarted.tick(start.timestamp() + 60)
		assert link.status["frc"] == charger.FORCE_ON
		link.connected = False
		await restarted.tick(end.timestamp())
		link.connected = True
		await restarted.tick(end.timestamp() + HOUR)
		assert link.status["frc"] == charger.FORCE_OFF

	asyncio.run(scenario())


def test_a_charger_that_needs_a_chip_is_not_kept_blocked(setup):
	link, controller = setup
	link.status.update(acs=charger.ACCESS_AUTH, car=charger.CAR_CHARGING, trx=1)

	async def scenario():
		await controller.stop()
		await controller.tick()
		assert (link.status["trx"], link.status["frc"]) == (None, charger.FORCE_NEUTRAL)
		assert controller.load().mode == "normal"
		link.status["car"] = charger.CAR_WAITING
		assert charger.overview()["charger_state"] == "needs_chip"

	asyncio.run(scenario())


def test_a_charger_that_keeps_its_session_stays_blocked(setup):
	link, controller = setup
	link.status.update(acs=charger.ACCESS_AUTH, trx=1)

	async def ignore(key, value):
		if key != "trx":
			link.status[key] = value

	link.set_value = ignore

	async def scenario():
		await controller.stop()
		await controller.tick()
		assert link.status["frc"] == charger.FORCE_OFF
		assert controller.load().mode == "blocked"

	asyncio.run(scenario())


def test_a_restarted_charger_is_blocked_again(setup):
	link, controller = setup

	async def scenario():
		await controller.stop()
		link.status["frc"] = charger.FORCE_NEUTRAL
		await controller.tick()
		assert link.status["frc"] == charger.FORCE_OFF

	asyncio.run(scenario())


def test_charge_now_waits_for_the_car_and_ends_when_it_leaves(setup):
	link, controller = setup
	link.status["car"] = charger.CAR_IDLE

	async def scenario():
		await controller.start(charger.MODE_ECO, 2)
		now = datetime.now().timestamp()
		await controller.tick(now + 600)
		assert controller.load().mode == "charging"
		assert link.status["trx"] is None and link.status["frc"] == charger.FORCE_NEUTRAL
		link.status["car"] = charger.CAR_WAITING
		await controller.tick(now + 700)
		assert link.status["trx"] == 2
		link.status["car"] = charger.CAR_IDLE
		await controller.tick(now + 800)
		await controller.tick(now + 900)
		assert controller.load().mode == "normal"

	asyncio.run(scenario())


def test_nothing_is_written_while_the_charger_follows_its_own_rules(setup):
	link, controller = setup
	asyncio.run(controller.tick())
	assert link.writes == []


def test_a_setting_the_charger_ignores_is_not_written_on_every_tick(setup):
	link, controller = setup

	async def ignore(key, value):
		link.writes.append((key, value))

	link.set_value = ignore

	async def scenario():
		await controller.stop()
		now = datetime.now().timestamp()
		for second in range(0, 50, 5):
			await controller.tick(now + second)
		assert link.writes == [("frc", charger.FORCE_OFF)]
		await controller.tick(now + 70)
		assert len(link.writes) == 2

	asyncio.run(scenario())


def test_commands_through_the_dashboard(setup, monkeypatch):
	link, _ = setup
	monkeypatch.setattr(main, "_dashboard_is_authorized", lambda request: True)
	http = TestClient(main.app)

	def post(**payload):
		return http.post("/dashboard/settings/action", json=payload)

	status = post(action="charger-status").json()
	assert status["chips"] == [{"id": 1, "name": "Car"}, {"id": 2, "name": ""}]
	assert "secret" not in json.dumps(status)

	start, end = _window()
	times = {"start": start.strftime("%Y-%m-%dT%H:%M"), "end": end.strftime("%Y-%m-%dT%H:%M")}
	body = post(action="charger-schedule", mode="standard", chip=1, **times).json()
	assert body["charger_control"] == "scheduled"
	assert body["charger_end_epoch"] - body["charger_start_epoch"] == 6 * HOUR
	assert post(action="charger-stop").json()["charger_state"] == "blocked"
	released = post(action="charger-release").json()
	assert released["charger_control"] == "normal"
	assert (released["charger_charge_mode"], released["charger_chip"]) == (None, None)

	assert post(action="charger-start", mode="standard", chip=7).json()["detail"] == "invalid_chip"
	assert post(action="charger-start", mode="turbo", chip=1).json()["detail"] == "invalid_mode"
	assert post(action="charger-schedule", mode="eco", chip=1, start=times["end"], end=times["start"]).status_code == 400
	assert post(action="charger-schedule", mode="eco", chip=1, start="x", end="y").json()["detail"] == "invalid_window"
	link.connected = False
	assert post(action="charger-stop").status_code == 503


def test_commands_need_a_login(setup, monkeypatch):
	link, _ = setup
	monkeypatch.setattr(main, "_dashboard_is_authorized", lambda request: False)
	assert TestClient(main.app).post("/dashboard/settings/action", json={"action": "charger-stop"}).status_code == 401
	assert link.writes == []


def _ready_setup(controller, prices):
	async def known(first, count):
		return {hour: price for hour, price in prices.items() if first <= hour < first + count * HOUR}

	controller.prices = known


def _this_hour() -> datetime:
	return datetime.now(ZoneInfo("Europe/Copenhagen")).replace(minute=0, second=0, microsecond=0)


def test_a_plan_to_be_ready_charges_in_the_cheapest_hours_and_stops_at_its_energy(setup, monkeypatch):
	link, controller = setup
	monkeypatch.setattr(settings, "wattpilot_charge_kw", 11.0)
	now = _this_hour().timestamp()
	hours = [now + i * HOUR for i in range(10)]
	price = dict(zip(hours, (3, 3, 3, 1.0, 1.2, 3, 0.9, 3, 3, 3)))
	_ready_setup(controller, price)

	async def scenario():
		await controller.ready_by(datetime.fromtimestamp(hours[-1] + HOUR, ZoneInfo("Europe/Copenhagen")), 30, charger.MODE_STANDARD, 1)
		assert list(controller.ready.shares) == [hours[3], hours[4], hours[6]]
		assert link.status["frc"] == charger.FORCE_OFF
		assert charger.overview()["charger_state"] == "ready_wait"

		link.status["wh"] = 5000
		charged_in = []
		for minute in range(0, 600, 5):
			moment = now + minute * 60
			await controller.tick(moment)
			if link.status["frc"] == charger.FORCE_ON:
				charged_in.append(moment - moment % HOUR)
				link.status["wh"] += 11000 * 5 / 60
				link.status.update(car=charger.CAR_CHARGING, nrg=[0] * 11 + [11000])
			else:
				link.status.update(car=charger.CAR_WAITING, nrg=[0] * 12)
		assert set(charged_in) == {hours[3], hours[4], hours[6]}
		assert 30 <= controller.load().charged_kwh < 31.5
		assert charger.overview()["charger_state"] == "ready_done"

	asyncio.run(scenario())


def test_a_car_that_charges_slower_than_expected_gets_more_hours(setup, monkeypatch):
	link, controller = setup
	monkeypatch.setattr(settings, "wattpilot_charge_kw", 11.0)
	now = _this_hour().timestamp()
	prices = {now + i * HOUR: 1.0 + i / 10 for i in range(8)}
	_ready_setup(controller, prices)

	async def scenario():
		end = datetime.fromtimestamp(now + 8 * HOUR, ZoneInfo("Europe/Copenhagen"))
		await controller.ready_by(end, 20, charger.MODE_STANDARD, 1)
		link.status["wh"] = 0
		for minute in range(0, 480):
			await controller.tick(now + minute * 60)
			charging = link.status["frc"] == charger.FORCE_ON
			link.status["wh"] += 3700 / 60 if charging else 0
			link.status.update(car=2 if charging else 3, nrg=[0] * 11 + [3700 if charging else 0])
		assert controller.load().charged_kwh >= 19.9
		await controller.tick(end.timestamp())
		assert link.status["frc"] == charger.FORCE_OFF and controller.load().mode == "blocked"

	asyncio.run(scenario())


def test_too_little_time_uses_every_hour_and_an_unknown_price_is_the_day_befores():
	now = 1_800_000_000 - 1_800_000_000 % HOUR
	chosen = charger.choose_hours(now + 1800, now + 2 * HOUR, 60, 11, {now: 1.0, now + HOUR: 2.0})
	assert chosen.shares == {now: 0.5, now + HOUR: 1.0} and chosen.reachable_kwh == 16.5 and not chosen.estimated
	yesterday = {now - 23 * HOUR: 0.5}
	chosen = charger.choose_hours(now, now + 3 * HOUR, 5, 11, {now: 1.0, now + 2 * HOUR: 1.0, **yesterday})
	assert list(chosen.shares) == [now + HOUR] and chosen.estimated


def test_the_energy_goes_on_from_where_it_was_after_a_restart_and_a_new_plug(setup):
	link, controller = setup
	end = _this_hour() + timedelta(hours=9)

	async def scenario():
		link.status["wh"] = 1000
		await controller.ready_by(end, 40, charger.MODE_STANDARD, 1, battery_limit=40)
		now = datetime.now().timestamp()
		link.status["wh"] = 6000
		await charger.ChargerController(link).tick(now + 5)
		link.status["wh"] = 2000
		await charger.ChargerController(link).tick(now + 10)
		assert controller.load().charged_kwh == pytest.approx(7.0)
		assert controller.load().battery_limit == 40

	asyncio.run(scenario())


def test_eco_takes_more_than_the_energy_in_the_hours_under_the_max_price(setup):
	link, controller = setup
	now = _this_hour().timestamp()
	_ready_setup(controller, {now: 1.0, now + HOUR: 2.0, now + 2 * HOUR: 3.0})

	async def scenario():
		end = datetime.fromtimestamp(now + 3 * HOUR, ZoneInfo("Europe/Copenhagen"))
		await controller.ready_by(end, 5, charger.MODE_ECO, 1, 2.0)
		link.status["wh"] = 0
		await controller.tick()
		link.status["wh"] = 6000
		for hour, force in ((1, charger.FORCE_ON), (2, charger.FORCE_OFF)):
			await controller.tick(now + hour * HOUR + 10)
			assert link.status["frc"] == force

	asyncio.run(scenario())


def test_a_plan_to_be_ready_repeats_on_the_days_it_is_to_be_ready(setup):
	link, controller = setup
	end = (_this_hour() + timedelta(days=1)).replace(hour=7)
	days = charger.parse_repeat({"repeat": [end.weekday(), (end.weekday() + 3) % 7]})

	async def scenario():
		await controller.ready_by(end, 30, charger.MODE_STANDARD, 1, None, days, 100)
		await controller.tick(end.timestamp())
		control = controller.load()
		following = end + timedelta(days=3)
		assert (control.mode, control.target_kwh, control.battery_limit) == ("scheduled", 30, 100)
		assert control.end_epoch == following.timestamp()
		assert control.start_epoch == (following - timedelta(days=1)).timestamp()
		assert not control.charged_kwh and link.status["frc"] == charger.FORCE_OFF

	asyncio.run(scenario())


def test_the_battery_choice_counts_only_while_the_car_charges(setup):
	link, controller = setup

	async def scenario():
		await controller.start(charger.MODE_STANDARD, 1, None, 40)
		assert controller.battery_limit_now() is None
		link.status["car"] = charger.CAR_CHARGING
		assert controller.battery_limit_now() == 40
		await controller.stop()
		assert controller.battery_limit_now() is None

	asyncio.run(scenario())


@pytest.mark.parametrize("limit, soc, plan, expected", [
	(None, 80, "auto", "auto"),
	(100, 80, "auto", "hold"),
	(100, 80, "charge", "charge"),
	(40, 80, "hold", "auto"),
	(40, 80, "auto", "auto"),
	(40, 40, "auto", "hold"),
	(40, 80, "charge", "charge"),
])
def test_the_inverter_follows_the_battery_choice_while_the_car_charges(monkeypatch, limit, soc, plan, expected):
	monkeypatch.setattr(charger, "is_configured", lambda: True)
	monkeypatch.setattr(charger.controller, "battery_limit_now", lambda: limit)

	class Inverter:
		async def get_realtime(self):
			return type("Realtime", (), {"battery_soc": soc})()

	monkeypatch.setattr(main.scheduler, "inverter_client", Inverter())
	monkeypatch.setattr(main.scheduler, "_car_limit_reached", False)
	assert asyncio.run(main.scheduler._action_while_car_charges(plan)) == expected


def _outlook(prices, net=2.0, refills=()):
	return [HourOutlook(i * HOUR, price, net, i in refills) for i, price in enumerate(prices)]


def test_the_battery_advice():
	battery = BatteryOutlook(soc=90, capacity_kwh=20, min_soc=5, wear=0.05)
	# Cheap now and dear later: the house needs all of it
	advice = advise(_outlook([1, 1, 3, 3, 3, 3, 3, 3, 3, 3]), {0.0, HOUR}, battery)
	assert (advice["use"], advice["reason"], advice["later_price"]) == (False, "house", 3.0)
	# Dear now, with two dear hours before the plan fills it again cheaply: the rest may go to the car
	advice = advise(_outlook([3, 3.5, 3.5, 1, 1], refills=(3,)), {0.0}, battery)
	assert (advice["use"], advice["reason"], advice["limit"]) == (True, "spare", 30)
	# Nothing dear is coming, but filling it again costs more than the grid does now
	assert advise(_outlook([1, 1, 1, 1]), {0.0}, battery)["reason"] == "refill"
	assert advise(_outlook([1, 1], refills=(0,)), {0.0}, battery)["reason"] == "filling"
	assert advise(_outlook([None, 1]), {0.0}, battery)["reason"] == "unknown"
	battery.soc = 8
	assert advise(_outlook([3, 1, 1]), {0.0}, battery)["reason"] == "empty"
	assert not advise(_outlook([3, 1, 1]), set(), battery)["use"]


def test_the_preview_and_the_plan_through_the_dashboard(setup, monkeypatch):
	link, controller = setup
	monkeypatch.setattr(main, "_dashboard_is_authorized", lambda request: True)
	now = _this_hour().timestamp()
	_ready_setup(controller, {now + i * HOUR: 3.0 - i / 10 for i in range(-24, 12)})

	async def outlook(moment, prices):
		return [HourOutlook(now + i * HOUR, prices.get(now + i * HOUR), 1.0) for i in range(12)], {now + 5 * HOUR: 60.0}

	monkeypatch.setattr(main, "_charger_outlook", outlook)
	http = TestClient(main.app)
	end = _this_hour() + timedelta(hours=8)
	payload = {"kind": "ready", "mode": "standard", "chip": 1, "kwh": 20, "end": end.isoformat(), "battery": 40}

	body = http.post("/dashboard/settings/action", json={"action": "charger-preview", **payload}).json()
	assert body["hours"] == [now + 6 * HOUR, now + 7 * HOUR] and body["enough"] and not body["estimated"]
	assert body["battery"]["soc"] == 60
	assert link.writes == []

	body = http.post("/dashboard/settings/action", json={"action": "charger-ready", **payload}).json()
	assert (body["charger_target_kwh"], body["charger_battery_limit"]) == (20, 40)
	assert body["charger_next_epoch"] == now + 6 * HOUR
	for wrong, detail in (({"kwh": 0}, "invalid_target"), ({"battery": 101}, "invalid_battery"), ({"end": "x"}, "invalid_window")):
		reply = http.post("/dashboard/settings/action", json={"action": "charger-ready", **payload, **wrong})
		assert reply.json()["detail"] == detail


@pytest.mark.parametrize("password, line", [("plain-1", "plain-1"), ("a#b $c\"d", "'a#b $c\"d'")])
def test_setup_is_saved_only_after_a_login(setup, monkeypatch, tmp_path, password, line):
	env_file = tmp_path / ".env"
	env_file.write_text("A=1\n")
	monkeypatch.setitem(type(settings).model_config, "env_file", str(env_file))
	monkeypatch.setattr(main, "_dashboard_is_authorized", lambda request: True)
	monkeypatch.setattr(charger, "reconfigure", lambda: None)
	http = TestClient(main.app)

	async def refuse(host, secret):
		raise WattpilotError("wrong_password")

	async def accept(host, secret):
		assert (host, secret) == ("192.0.2.10", password)

	payload = {"action": "charger-setup", "host": "192.0.2.10", "password": password}
	monkeypatch.setattr(main, "check_login", refuse)
	assert http.post("/dashboard/settings/action", json=payload).json()["detail"] == "wrong_password"
	assert env_file.read_text() == "A=1\n"

	monkeypatch.setattr(main, "check_login", accept)
	assert http.post("/dashboard/settings/action", json=payload).status_code == 200
	assert f"POWERBUDDY_WATTPILOT_PASSWORD={line}\n" in env_file.read_text()

	from dotenv import dotenv_values
	assert dotenv_values(env_file)["POWERBUDDY_WATTPILOT_PASSWORD"] == password
	bad = {**payload, "password": "a'b"}
	assert http.post("/dashboard/settings/action", json=bad).json()["detail"] == "password_characters"


def test_link_logs_in_reads_and_writes_over_the_local_protocol():
	serial, password = "12345678", "pass#word"
	key = hash_password(password, serial, "bcrypt")
	received = []

	async def device(socket):
		await socket.send(json.dumps({"type": "hello", "serial": serial, "devicetype": "wattpilot_flex", "secured": True}))
		await socket.send(json.dumps({"type": "authRequired", "token1": "a", "token2": "b", "hash": "bcrypt"}))
		answer = json.loads(await socket.recv())
		if answer["hash"] != auth_response("a", "b", answer["token3"], key):
			await socket.send(json.dumps({"type": "authError", "message": "Wrong password"}))
			return
		await socket.send(json.dumps({"type": "authSuccess"}))
		await socket.send(json.dumps({"type": "fullStatus", "partial": True, "status": {"car": 3}}))
		await socket.send(json.dumps({"type": "fullStatus", "partial": False, "status": {"frc": 0}}))
		async for raw in socket:
			envelope = json.loads(raw)
			assert envelope["hmac"] == hmac.new(key, envelope["data"].encode(), hashlib.sha256).hexdigest()
			command = json.loads(envelope["data"])
			received.append((command["key"], command["value"]))
			success = command["key"] != "bad"
			await socket.send(json.dumps({
				"type": "response", "requestId": envelope["requestId"], "success": success,
				"status": {command["key"]: command["value"]} if success else None,
			}))

	async def scenario():
		async with serve(device, "127.0.0.1", 0) as server:
			host = f"127.0.0.1:{server.sockets[0].getsockname()[1]}"
			with pytest.raises(WattpilotError, match="wrong_password"):
				await check_login(host, "wrong")
			await check_login(host, password)

			link = WattpilotLink()
			link.configure(host, password)
			task = asyncio.create_task(link.run())
			async with asyncio.timeout(5):
				while not link.connected:
					await asyncio.sleep(0.01)
			assert link.status == {"car": 3, "frc": 0}
			await link.set_value("frc", 1)
			assert link.status["frc"] == 1 and received == [("frc", 1)]
			with pytest.raises(WattpilotError, match="rejected"):
				await link.set_value("bad", 1)
			task.cancel()
			await asyncio.gather(task, return_exceptions=True)

	asyncio.run(scenario())
