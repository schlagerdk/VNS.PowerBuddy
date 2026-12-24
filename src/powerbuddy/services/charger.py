from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta
import logging
import time
from typing import Any, Awaitable, Callable
from zoneinfo import ZoneInfo

from powerbuddy.config import settings
from powerbuddy.database import SessionLocal
from powerbuddy.models import ChargerControl
from powerbuddy.services.wattpilot_link import WattpilotError, WattpilotLink

logger = logging.getLogger(__name__)

# The charger's own codes
CAR_IDLE, CAR_CHARGING, CAR_WAITING, CAR_COMPLETE = 1, 2, 3, 4
FORCE_NEUTRAL, FORCE_OFF, FORCE_ON = 0, 1, 2
MODE_STANDARD, MODE_ECO = 3, 4
# Access control: the charger needs a chip or the app before it charges
ACCESS_AUTH = 1

_TICK_SECONDS = 5.0
# Writes the charger did not act on are tried again, but not on every tick
_REWRITE_SECONDS = 60.0
# Some chargers refuse to end a session while the car is plugged in: that is not asked for every minute
_SESSION_SECONDS = 3600.0
# The car must be gone this long before it counts as unplugged
_UNPLUGGED_SECONDS = 60.0
_MAX_WINDOW = timedelta(hours=48)
_MAX_REPEATED_WINDOW = timedelta(hours=24)
_ALL_DAYS = 0b1111111
# Eco's price limit: the price of an hour is asked for again this often
_PRICE_SECONDS = 600.0
_MAX_PRICE_LIMIT = 20.0
_MAX_AHEAD = timedelta(days=7)
# A plan to be ready by a time: which hours it charges in is worked out again this often, with a little time to spare
_READY_SECONDS = 300.0
_READY_MARGIN = 1.1
_MAX_TARGET_KWH = 150.0
# The car's own power counts once it has charged this long and at this much
_STEADY_SECONDS = 120.0
_STEADY_KW = 1.0
_HOUR = 3600.0


@dataclass(slots=True)
class ReadyHours:
	"""The hours a plan to be ready by a time charges in: each hour's start, and how much of it."""

	shares: dict[float, float]
	# What the car can get before the time, at the most
	reachable_kwh: float
	# True when a price is not known yet, and the choice may change when it is
	estimated: bool


def likely_price(hour: float, prices: dict[float, float]) -> float | None:
	"""An hour's price, or while it is not known the one of the same hour the day before."""
	return prices.get(hour, prices.get(hour - 24 * _HOUR))


def choose_hours(now: float, end: float, energy_kwh: float, kw: float, prices: dict[float, float]) -> ReadyHours:
	"""The cheapest hours that give this energy before the end; all of them when there are too few."""
	average = sum(prices.values()) / len(prices) if prices else 0.0
	slots: list[tuple[float, float, float]] = []
	estimated = False
	hour = now - now % _HOUR
	while hour < end:
		estimated = estimated or hour not in prices
		price = likely_price(hour, prices)
		if price is None:
			price = average
		slots.append((price, hour, (min(end, hour + _HOUR) - max(now, hour)) / _HOUR))
		hour += _HOUR
	reachable = sum(share for _, _, share in slots) * kw
	missing = energy_kwh / kw * _READY_MARGIN
	shares: dict[float, float] = {}
	for _, hour, share in sorted(slots):
		if missing <= 0.001:
			break
		shares[hour] = min(share, missing)
		missing -= share
	return ReadyHours(dict(sorted(shares.items())), reachable, estimated)


class ChargerController:
	"""
	Decides whether the car may charge.

	normal: the charger follows its own rules. scheduled: one window, and no charging outside it. charging: from now on.
	blocked: no charging. releasing: on the way back to normal, until the charger has confirmed it.
	A window is used once: when it ends the car stays blocked, until it is unplugged or the user decides otherwise.
	A charger that needs a chip or the app is not kept blocked: its session is ended instead, and it waits for a chip.
	A plan that repeats moves on to its next window instead of ending, and the car may not charge between its windows.
	A plan with a target is to be ready by its window's end: it charges in the cheapest hours that give the energy.
	"""

	def __init__(self, link: WattpilotLink) -> None:
		self.link = link
		self._lock = asyncio.Lock()
		self._idle_since: float | None = None
		self._written: dict[str, tuple[Any, float]] = {}
		# The price in kr per kWh of the hour a moment is in, or None when it is not known; set by the app
		self.price_at: Callable[[float], Awaitable[float | None]] | None = None
		self._price: tuple[float, float, float | None] | None = None
		# True while Eco's price limit keeps the car from charging
		self.held_by_price = False
		# The known prices of a number of hours from a moment, by each hour's start; set by the app
		self.prices: Callable[[float, int], Awaitable[dict[float, float]]] | None = None
		self.ready: ReadyHours | None = None
		# True while a plan to be ready by a time waits for its hours, or has given its energy
		self.waiting = False
		self._ready_key: tuple[Any, ...] | None = None
		self._ready_at = 0.0
		self._ready_on = False
		self._charging_since: float | None = None
		self._seen_kw: float | None = None

	def load(self) -> ChargerControl:
		with SessionLocal() as session:
			control = session.get(ChargerControl, 1)
			if control is None:
				control = ChargerControl(id=1, mode="normal", charge_mode=MODE_STANDARD, seen_car=False, expired=False)
				session.add(control)
				session.commit()
			return control

	def _save(self, control: ChargerControl) -> None:
		with SessionLocal() as session:
			session.merge(control)
			session.commit()

	async def run(self) -> None:
		while True:
			try:
				await self.tick()
			except Exception:
				logger.exception("Charger control failed")
			await asyncio.sleep(_TICK_SECONDS)

	async def tick(self, now: float | None = None) -> None:
		async with self._lock:
			now = time.time() if now is None else now
			control = self.load()
			self._expire(control, now)
			self.held_by_price = self.waiting = False
			if not self.link.connected:
				self._idle_since = None
				return
			self._follow_car(control, now)
			await self._apply(control, now)

	def _expire(self, control: ChargerControl, now: float) -> None:
		if control.mode != "scheduled" or now < (control.end_epoch or 0):
			return
		if control.repeat_days:
			control.start_epoch, control.end_epoch = _following(control, now)
			control.charged_kwh, control.counter_wh, control.finished = None, None, False
			self._save(control)
			logger.info("The charging window has ended: the plan repeats from %s", datetime.fromtimestamp(control.start_epoch))
			return
		if control.target_kwh is not None and (control.charged_kwh or 0.0) >= control.target_kwh:
			control.finished = True
		control.mode, control.expired = "blocked", True
		self._save(control)
		logger.info("The one-time charging has ended: the car may no longer charge")

	def _follow_car(self, control: ChargerControl, now: float) -> None:
		car = self.link.status.get("car")
		if car in (CAR_CHARGING, CAR_WAITING, CAR_COMPLETE) and not control.seen_car:
			control.seen_car = True
			self._save(control)
		if car != CAR_IDLE:
			self._idle_since = None
			return
		if self._idle_since is None:
			self._idle_since = now
		if now - self._idle_since < _UNPLUGGED_SECONDS:
			return
		if control.mode == "blocked" or (control.mode == "charging" and control.seen_car):
			control.mode = "releasing"
			self._save(control)
			logger.info("The car is unplugged: the charger follows its own rules again")

	async def _apply(self, control: ChargerControl, now: float) -> None:
		if control.mode == "normal":
			return

		status = self.link.status
		active = control.mode == "charging" or (control.mode == "scheduled" and now >= (control.start_epoch or 0))
		if active:
			self._note_finished(control)
			if control.previous_charge_mode is None and status.get("lmo") not in (None, control.charge_mode):
				control.previous_charge_mode = status["lmo"]
				self._save(control)
			await self._want("lmo", control.charge_mode, now)
			if control.chip is not None and status.get("car") != CAR_IDLE:
				await self._want("trx", control.chip, now)
			if control.mode == "scheduled" and control.target_kwh is not None:
				self._count(control, now)
				charge = await self._ready_charges(control, now)
				self.waiting = not charge
				await self._want("frc", FORCE_ON if charge else FORCE_OFF, now)
				return
			if control.charge_mode == MODE_ECO and control.max_price is not None:
				# PowerBuddy knows the full price: Eco charges in the hours at or under the limit, and not in the others
				price = await self._hour_price(now)
				self.held_by_price = price is not None and price > control.max_price
				await self._want("frc", FORCE_OFF if self.held_by_price else FORCE_ON, now)
				return
			# Eco decides for itself when there is cheap or solar power; Standard charges throughout
			await self._want("frc", FORCE_ON if control.charge_mode == MODE_STANDARD else FORCE_NEUTRAL, now)
			return

		force = FORCE_NEUTRAL if control.mode == "releasing" else FORCE_OFF
		# Stop first, and only then put the charger's own mode back
		stopped = await self._want("frc", force, now) if force == FORCE_OFF else True
		restored = True
		if stopped and control.previous_charge_mode is not None:
			restored = await self._want("lmo", control.previous_charge_mode, now)
			if restored:
				control.previous_charge_mode = None
				self._save(control)
		if control.mode == "blocked" and stopped and restored and status.get("acs") == ACCESS_AUTH:
			# Without a session such a charger does not charge until a chip or the app starts one, so it can be let go
			if await self._want("trx", None, now, _SESSION_SECONDS):
				control.mode, control.expired = "releasing", False
				self._save(control)
				logger.info("The charging session has ended: the charger waits for a chip again")
			return
		if control.mode == "releasing" and restored and await self._want("frc", force, now):
			control.mode, control.expired = "normal", False
			self._save(control)

	def _note_finished(self, control: ChargerControl) -> None:
		"""Remember that the car stopped by itself while it was allowed to charge: it is full."""
		status = self.link.status
		if status.get("frc") != FORCE_ON or status.get("car") not in (CAR_CHARGING, CAR_COMPLETE):
			return
		finished = status["car"] == CAR_COMPLETE
		if bool(control.finished) != finished:
			control.finished = finished
			self._save(control)

	def _count(self, control: ChargerControl, now: float) -> None:
		"""Add what the car has had since the last time to the plan's energy, and note the power it charges at."""
		status = self.link.status
		counter = status.get("wh")
		if isinstance(counter, (int, float)):
			if control.counter_wh is None:
				control.charged_kwh, control.counter_wh = control.charged_kwh or 0.0, float(counter)
				self._save(control)
			else:
				# The charger counts from zero again when a car is plugged in
				added = counter - control.counter_wh if counter >= control.counter_wh else float(counter)
				if added >= 20 or counter < control.counter_wh:
					control.charged_kwh = (control.charged_kwh or 0.0) + added / 1000.0
					control.counter_wh = float(counter)
					self._save(control)
		if status.get("car") != CAR_CHARGING:
			self._charging_since = None
			return
		if self._charging_since is None:
			self._charging_since = now
		kw = _power_w(status) / 1000.0
		if now - self._charging_since >= _STEADY_SECONDS and kw >= _STEADY_KW:
			self._seen_kw = kw

	async def _ready_charges(self, control: ChargerControl, now: float) -> bool:
		"""Whether a plan to be ready by a time charges now."""
		hour = now - now % _HOUR
		left = max(0.0, control.target_kwh - (control.charged_kwh or 0.0))
		key = (hour, control.end_epoch, left <= 0, self.link.status.get("car") == CAR_IDLE)
		# The choice stands for a while, so the car does not start and stop with every small change in its power
		if key == self._ready_key and now - self._ready_at < _READY_SECONDS:
			return self._ready_on
		prices = await self.known_prices(now, control.end_epoch)
		self.ready = choose_hours(now, control.end_epoch, left, self._seen_kw or settings.wattpilot_charge_kw, prices)
		charge = hour in self.ready.shares
		if not charge and control.charge_mode == MODE_ECO and control.max_price is not None:
			# Eco takes more than the energy asked for, in the hours at or under the max price
			charge = hour in prices and prices[hour] <= control.max_price
		self._ready_key, self._ready_at, self._ready_on = key, now, charge
		return charge

	async def known_prices(self, now: float, end: float) -> dict[float, float]:
		"""The known prices until the end, and those of the day before, which stand in for the ones not known yet."""
		if self.prices is None:
			return {}
		first = now - now % _HOUR - 24 * _HOUR
		try:
			return await self.prices(first, max(1, int((end - first + _HOUR - 1) // _HOUR)))
		except Exception as exc:
			logger.warning("Charger: the prices are not known (%s)", exc)
			return {}

	def battery_limit_now(self) -> int | None:
		"""How far down the home battery may help the car while it charges; None when the battery plan decides."""
		if not self.link.connected or self.link.status.get("car") != CAR_CHARGING:
			return None
		control = self.load()
		return control.battery_limit if control.mode in ("scheduled", "charging") else None

	async def _hour_price(self, now: float) -> float | None:
		"""The price of this hour; an hour whose price is not known does not stop the charging."""
		hour = now - now % 3600
		if self._price and self._price[0] == hour and now - self._price[1] < _PRICE_SECONDS:
			return self._price[2]
		price = None
		if self.price_at is not None:
			try:
				price = await self.price_at(now)
			except Exception as exc:
				logger.warning("Charger: the price of this hour is not known (%s)", exc)
		self._price = (hour, now, price)
		return price

	async def _want(self, key: str, value: Any, now: float, retry: float = _REWRITE_SECONDS) -> bool:
		"""Bring one setting of the charger to this value; True when the charger says it has it."""
		if self.link.status.get(key) == value:
			self._written.pop(key, None)
			return True
		last = self._written.get(key)
		if last is not None and last[0] == value and now - last[1] < retry:
			return False
		self._written[key] = (value, now)
		try:
			await self.link.set_value(key, value)
			logger.info("Wattpilot: %s set to %s", key, value)
		except WattpilotError as exc:
			logger.warning("Wattpilot: could not set %s to %s (%s)", key, value, exc)
		if self.link.status.get(key) != value:
			return False
		self._written.pop(key, None)
		return True

	async def schedule(
		self,
		start: datetime,
		end: datetime,
		charge_mode: int,
		chip: int | None,
		max_price: float | None = None,
		repeat_days: int | None = None,
		battery_limit: int | None = None,
	) -> None:
		now = datetime.now(ZoneInfo(settings.timezone))
		if end <= start or end <= now or end - start > _MAX_WINDOW or start - now > _MAX_AHEAD:
			raise ValueError("invalid_window")
		if repeat_days is not None and (not 0 < repeat_days <= _ALL_DAYS or end - start > _MAX_REPEATED_WINDOW):
			raise ValueError("invalid_repeat")
		await self._change(
			"scheduled", charge_mode, chip, start.timestamp(), end.timestamp(), max_price, repeat_days,
			battery_limit=battery_limit,
		)

	async def ready_by(
		self,
		end: datetime,
		target_kwh: float,
		charge_mode: int,
		chip: int | None,
		max_price: float | None = None,
		repeat_days: int | None = None,
		battery_limit: int | None = None,
	) -> None:
		"""Give the car at least this energy before a time, in the cheapest hours until then."""
		now = datetime.now(ZoneInfo(settings.timezone))
		if end <= now or end - now > _MAX_WINDOW:
			raise ValueError("invalid_window")
		await self._change(
			"scheduled", charge_mode, chip, now.timestamp(), end.timestamp(), max_price, repeat_days,
			target_kwh, battery_limit,
		)

	async def start(
		self, charge_mode: int, chip: int | None, max_price: float | None = None, battery_limit: int | None = None,
	) -> None:
		await self._change("charging", charge_mode, chip, max_price=max_price, battery_limit=battery_limit)

	async def stop(self) -> None:
		control = self.load()
		if control.mode == "scheduled" and control.repeat_days and time.time() >= (control.start_epoch or 0):
			# Stopping one charging of a plan that repeats skips to the plan's next window
			await self._change(
				"scheduled", control.charge_mode, control.chip,
				*_following(control, control.end_epoch),
				control.max_price, control.repeat_days, control.target_kwh, control.battery_limit,
			)
			return
		await self._change("blocked")

	async def release(self) -> None:
		await self._change("releasing")

	async def _change(
		self,
		mode: str,
		charge_mode: int | None = None,
		chip: int | None = None,
		start: float | None = None,
		end: float | None = None,
		max_price: float | None = None,
		repeat_days: int | None = None,
		target_kwh: float | None = None,
		battery_limit: int | None = None,
	) -> None:
		if not self.link.connected:
			raise WattpilotError("unreachable")
		async with self._lock:
			control = self.load()
			control.mode, control.start_epoch, control.end_epoch = mode, start, end
			control.seen_car, control.expired, control.finished = False, False, False
			if charge_mode is not None:
				control.charge_mode, control.chip = charge_mode, chip
				control.max_price = max_price if charge_mode == MODE_ECO else None
			control.repeat_days = repeat_days if mode == "scheduled" else None
			control.target_kwh = target_kwh if mode == "scheduled" else None
			control.charged_kwh, control.counter_wh = None, None
			control.battery_limit = battery_limit
			self._save(control)
			self._idle_since = None
			self._written.clear()
			self._price = None
			self.ready = self._ready_key = self._charging_since = self._seen_kw = None
		logger.info("Charger control set to %s from the dashboard", mode)
		await self.tick()


def next_window(start_epoch: float, end_epoch: float, days: int, after: float) -> tuple[float, float]:
	"""The plan's next window that ends after a moment: the same clock times, on the next day it starts on."""
	zone = ZoneInfo(settings.timezone)
	first, last = datetime.fromtimestamp(start_epoch, zone), datetime.fromtimestamp(end_epoch, zone)
	span = (last.date() - first.date()).days
	ahead = max(0, (datetime.fromtimestamp(after, zone).date() - first.date()).days)
	for offset in range(1, ahead + 9):
		day = first.date() + timedelta(days=offset)
		if not days & (1 << day.weekday()):
			continue
		start = datetime.combine(day, first.time(), zone)
		end = datetime.combine(day + timedelta(days=span), last.time(), zone)
		if end.timestamp() > after:
			return start.timestamp(), end.timestamp()
	raise ValueError("invalid_repeat")


def next_ready(end_epoch: float, days: int, after: float) -> tuple[float, float]:
	"""The next time a repeating plan is to be ready by, on one of its days, and the day up to it to charge in."""
	zone = ZoneInfo(settings.timezone)
	last = datetime.fromtimestamp(end_epoch, zone)
	ahead = max(0, (datetime.fromtimestamp(after, zone).date() - last.date()).days)
	for offset in range(1, ahead + 9):
		day = last.date() + timedelta(days=offset)
		end = datetime.combine(day, last.time(), zone)
		if days & (1 << day.weekday()) and end.timestamp() > after:
			return datetime.combine(day - timedelta(days=1), last.time(), zone).timestamp(), end.timestamp()
	raise ValueError("invalid_repeat")


def _following(control: ChargerControl, after: float) -> tuple[float, float]:
	if control.target_kwh is not None:
		return next_ready(control.end_epoch, control.repeat_days, after)
	return next_window(control.start_epoch, control.end_epoch, control.repeat_days, after)


def _days(mask: int | None) -> list[int] | None:
	return [day for day in range(7) if mask & (1 << day)] if mask else None


def chips(status: dict[str, Any]) -> list[dict[str, Any]]:
	"""The ID chips stored in the charger, with the number a transaction names them by (0 is no chip)."""
	if isinstance(status.get("cards"), list):
		stored = [(card.get("cardId"), card.get("name")) for card in status["cards"] if isinstance(card, dict)]
	else:
		stored = [(status.get(f"c{slot}i"), status.get(f"c{slot}n")) for slot in range(10)]
	return [
		{"id": slot + 1, "name": str(name or "").strip()}
		for slot, (chip_id, name) in enumerate(stored)
		if chip_id
	]


def _power_w(status: dict[str, Any]) -> float:
	values = status.get("nrg")
	if isinstance(values, list) and len(values) > 11 and isinstance(values[11], (int, float)):
		return max(0.0, float(values[11]))
	return 0.0


def _state(status: dict[str, Any], control: ChargerControl, now: float) -> str:
	car = status.get("car")
	if not settings.wattpilot_password.get_secret_value():
		return "setup"
	if not link.connected:
		return "wrong_password" if link.error == "wrong_password" else "offline"
	if car == CAR_CHARGING:
		return "charging"
	if control.mode == "scheduled" and control.target_kwh is not None:
		if (control.charged_kwh or 0.0) >= control.target_kwh:
			return "ready_done"
		if now < (control.start_epoch or 0) or controller.waiting:
			return "ready_wait"
	if control.mode == "scheduled" and now < (control.start_epoch or 0):
		return "scheduled"
	if controller.held_by_price and control.mode in ("scheduled", "charging"):
		return "price_wait"
	if control.mode == "blocked":
		if control.finished and car != CAR_IDLE:
			return "complete"
		return "expired" if control.expired else "blocked"
	if car == CAR_IDLE:
		return "no_car"
	if car == CAR_COMPLETE:
		return "complete"
	if status.get("acs") == 1 and status.get("trx") is None:
		return "needs_chip"
	return "ready"


def is_configured() -> bool:
	return bool(settings.wattpilot_host.strip())


def energy_counter_wh() -> float | None:
	"""All the charger has ever given, by its own counter; None when it is not connected."""
	counter = link.status.get("eto") if link.connected else None
	return float(counter) if isinstance(counter, (int, float)) and not isinstance(counter, bool) else None


def overview(now: float | None = None) -> dict[str, Any]:
	"""What the card shows. Names of chips are only in details(), for those who are logged in."""
	now = time.time() if now is None else now
	status, control = link.status, controller.load()
	power = _power_w(status)
	energy = status.get("wh")
	planned = control.mode in ("scheduled", "charging")
	ready = control.mode == "scheduled" and control.target_kwh is not None
	coming = [hour for hour in controller.ready.shares if hour + _HOUR > now] if ready and controller.ready else []
	return {
		"charger_available": link.connected,
		"charger_charging": status.get("car") == CAR_CHARGING,
		"charger_power_w": power,
		"charger_stale": not link.connected,
		"charger_updated_at_epoch": now,
		"charger_error": link.error,
		"charger_configured": True,
		"charger_state": _state(status, control, now),
		"charger_control": control.mode,
		"charger_start_epoch": control.start_epoch if control.mode == "scheduled" else None,
		"charger_end_epoch": control.end_epoch if control.mode == "scheduled" else None,
		"charger_car_connected": status.get("car") in (CAR_CHARGING, CAR_WAITING, CAR_COMPLETE),
		"charger_session_kwh": round(float(energy) / 1000.0, 2) if isinstance(energy, (int, float)) else None,
		# What the plan charges with: the mode, and the chip by its number (names are in details() only)
		"charger_charge_mode": ("eco" if control.charge_mode == MODE_ECO else "standard") if planned else None,
		"charger_chip": control.chip if planned else None,
		"charger_max_price": control.max_price if planned and control.charge_mode == MODE_ECO else None,
		# The weekdays a repeating plan starts on, from Monday (0)
		"charger_repeat_days": _days(control.repeat_days) if control.mode == "scheduled" else None,
		# A plan to be ready by its end: the energy asked for, what the car has had, and the next hour it charges in
		"charger_target_kwh": control.target_kwh if ready else None,
		"charger_charged_kwh": round(control.charged_kwh or 0.0, 1) if ready else None,
		"charger_next_epoch": coming[0] if coming else None,
		"charger_battery_limit": control.battery_limit if planned else None,
	}


def details() -> dict[str, Any]:
	control, status = controller.load(), link.status
	return {
		**overview(),
		"host": settings.wattpilot_host,
		"has_password": bool(settings.wattpilot_password.get_secret_value()),
		"today": datetime.now(ZoneInfo(settings.timezone)).date().isoformat(),
		"chips": chips(status),
		"active_chip": status.get("trx"),
		"chip": control.chip,
		"charge_mode": control.charge_mode,
		"max_price": control.max_price,
		"repeat_days": _days(control.repeat_days),
		"charge_kw": settings.wattpilot_charge_kw,
	}


def parse_command(payload: dict[str, Any]) -> tuple[int, int, float | None]:
	"""The mode, chip and Eco's price limit of a command; raises ValueError for anything the charger does not have."""
	modes = {"standard": MODE_STANDARD, "eco": MODE_ECO}
	charge_mode = modes.get(str(payload.get("mode") or ""))
	if charge_mode is None:
		raise ValueError("invalid_mode")
	chip = payload.get("chip")
	if type(chip) is not int or chip not in {0, *(item["id"] for item in chips(link.status))}:
		raise ValueError("invalid_chip")
	limit = payload.get("max_price")
	if charge_mode != MODE_ECO or limit is None:
		return charge_mode, chip, None
	if type(limit) not in (int, float) or not 0 < limit <= _MAX_PRICE_LIMIT:
		raise ValueError("invalid_price")
	return charge_mode, chip, round(float(limit), 2)


def parse_repeat(payload: dict[str, Any]) -> int | None:
	"""The weekdays of a plan that repeats, from Monday (0), as bits; None for a plan that runs once."""
	days = payload.get("repeat")
	if days is None:
		return None
	if not isinstance(days, list) or not days or any(type(day) is not int or not 0 <= day <= 6 for day in days):
		raise ValueError("invalid_repeat")
	return sum({1 << day for day in days})


def parse_battery(payload: dict[str, Any]) -> int | None:
	"""The level the home battery may help the car down to; 100 keeps it out, None leaves it to the battery plan."""
	limit = payload.get("battery")
	if limit is None:
		return None
	if type(limit) is not int or not 0 <= limit <= 100:
		raise ValueError("invalid_battery")
	return limit


def parse_target(payload: dict[str, Any]) -> float:
	target = payload.get("kwh")
	if type(target) not in (int, float) or not 1 <= target <= _MAX_TARGET_KWH:
		raise ValueError("invalid_target")
	return float(target)


def parse_time(value: Any) -> datetime:
	parsed = datetime.fromisoformat(str(value or ""))
	return parsed if parsed.tzinfo else parsed.replace(tzinfo=ZoneInfo(settings.timezone))


def reconfigure() -> None:
	link.configure(settings.wattpilot_host, settings.wattpilot_password.get_secret_value())


async def run() -> None:
	reconfigure()
	await asyncio.gather(link.run(), controller.run())


link = WattpilotLink()
controller = ChargerController(link)
