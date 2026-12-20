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
