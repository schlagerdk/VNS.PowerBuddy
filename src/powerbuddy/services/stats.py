"""What the electricity came to: bought and sold energy per hour, day and month, and what battery and panels saved.

Every hour is integrated from the power snapshots and kept in `stats_hours` with the price it had, so a later change
of tariff, tax or supplier markup does not change what is already paid. Prices follow the one price model
(`tariff_service.total_tariff_ore_24h`). With electric heating, each hour's elafgift follows what was bought earlier in
the same calendar year, and the year so far is what the planner prices with.
"""
from __future__ import annotations

import asyncio
import calendar
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import math
from zoneinfo import ZoneInfo

from sqlalchemy import func, select

from powerbuddy.config import settings
from powerbuddy.database import SessionLocal
from powerbuddy.models import PowerSnapshot, PricePoint, StatsHour
from powerbuddy.services.tariff import NetworkTariffPeriod, export_price_ore, tariff_service

# Snapshots come every 5 minutes. After a longer pause the last reading does not say what happened since.
_MAX_SAMPLE_GAP = timedelta(minutes=10)
_HOUR = timedelta(hours=1)
# Before this many whole days the month says too little about how it ends
_FORECAST_DAYS = 7
# What is estimated, and which way is the careful one
_FORECAST_FIELDS = {
	"bill_kr": max, "import_kwh": max, "export_kwh": min, "pv_kwh": min, "saved_kr": min, "battery_kwh": max, "car_kwh": max,
}
_BATTERY_FIELDS = ("battery_solar_kwh", "battery_grid_kwh")
_ENERGY_FIELDS = (
	"import_kwh", "export_kwh", "load_kwh", "pv_kwh", "no_battery_import_kwh", "no_battery_export_kwh", *_BATTERY_FIELDS,
)

_refresh_lock = asyncio.Lock()


@dataclass(slots=True)
class Sample:
	# UTC without a zone, as SQLite returns it
	timestamp: datetime
	grid_w: float
	load_w: float
	pv_w: float
	meter_import_wh: float | None = None
	meter_export_wh: float | None = None
	# Negative while the battery charges
	battery_w: float = 0.0


def _metered_kwh(current: Sample, following: Sample) -> tuple[float, float] | None:
	"""What the meter's own counters say was bought and sold between two samples, when both have them."""
	if (
		current.meter_import_wh is None
		or current.meter_export_wh is None
		or following.meter_import_wh is None
		or following.meter_export_wh is None
	):
		return None
	bought = (following.meter_import_wh - current.meter_import_wh) / 1000.0
	sold = (following.meter_export_wh - current.meter_export_wh) / 1000.0
	# A counter that goes back is another meter, or one that was reset
	return (bought, sold) if bought >= 0.0 and sold >= 0.0 else None


def integrate(samples: Iterable[Sample]) -> dict[datetime, dict[str, float]]:
	"""Energy per hour (UTC), from each sample until the next one."""
	hours: dict[datetime, dict[str, float]] = {}

	def add(start: datetime, share: float, energy: dict[str, float]) -> None:
		hour = hours.setdefault(start.replace(minute=0, second=0, microsecond=0), dict.fromkeys(_ENERGY_FIELDS, 0.0))
		for name, kwh in energy.items():
			hour[name] += kwh * share

	previous: Sample | None = None
	for following in samples:
		current, previous = previous, following
		if current is None:
			continue
		span = following.timestamp - current.timestamp
		if span <= timedelta(0):
			continue
		metered = _metered_kwh(current, following)
		if span > _MAX_SAMPLE_GAP and metered is not None:
			# Only the meter knows: counted as bought and sold, with nothing saved by battery or panels
			bought, sold = metered
			energy = {
				"import_kwh": bought,
				"export_kwh": sold,
				"load_kwh": bought,
				"no_battery_import_kwh": bought,
				"no_battery_export_kwh": sold,
			}
		else:
			span = min(span, _MAX_SAMPLE_GAP)
			kilohours = span / _HOUR / 1000.0
			grid = current.grid_w * kilohours
			load = abs(current.load_w) * kilohours
			pv = max(0.0, current.pv_w) * kilohours
			bought, sold = max(0.0, grid), max(0.0, -grid)
			# The sun goes to the house first, so what is bought while the battery charges goes to the battery
			charged = max(0.0, -current.battery_w) * kilohours
			battery_grid = min(charged, bought)
			if metered is not None:
				bought, sold = metered
				# What the meter saw and the samples missed was used by the house, not saved by the battery
				load = max(0.0, load + (bought - sold) - grid)
			energy = {
				"import_kwh": bought,
				"export_kwh": sold,
				"load_kwh": load,
				"pv_kwh": pv,
				"no_battery_import_kwh": max(0.0, load - pv),
				"no_battery_export_kwh": max(0.0, pv - load),
				"battery_solar_kwh": min(charged - battery_grid, pv),
				"battery_grid_kwh": battery_grid,
			}
		start = current.timestamp
		end = start + span
		while start < end:
			stop = min(end, start.replace(minute=0, second=0, microsecond=0) + _HOUR)
			add(start, (stop - start) / span, energy)
			start = stop
	return hours


def integrate_car(readings: Iterable[tuple[datetime, float]]) -> dict[datetime, float]:
	"""What the car got per hour (UTC), from the charger's counter. A pause in the readings is spread evenly."""
	hours: dict[datetime, float] = {}
	previous: tuple[datetime, float] | None = None
	for following in readings:
		current, previous = previous, following
		if current is None:
			continue
		start, end = current[0], following[0]
		span = end - start
		charged = (following[1] - current[1]) / 1000.0
		# A counter that goes back is another charger, or one that was reset
		if span <= timedelta(0) or charged < 0.0:
			continue
		while start < end:
			hour = start.replace(minute=0, second=0, microsecond=0)
			stop = min(end, hour + _HOUR)
			hours[hour] = hours.get(hour, 0.0) + charged * ((stop - start) / span)
			start = stop
	return hours


def _local(hour_utc: datetime) -> datetime:
	return hour_utc.replace(tzinfo=timezone.utc).astimezone(ZoneInfo(settings.timezone)).replace(tzinfo=None)


def _year_start(year: int) -> datetime:
	"""New Year's midnight in local time, as UTC without a zone."""
	start = datetime(year, 1, 1, tzinfo=ZoneInfo(settings.timezone))
	return start.astimezone(timezone.utc).replace(tzinfo=None)


def _bought_before(session, hours: dict[datetime, datetime]) -> dict[datetime, float]:
	"""For each of these hours (UTC to local), what was bought earlier in its calendar year."""
	before: dict[datetime, float] = {}
	for year in sorted({local.year for local in hours.values()}):
		wanted = {hour for hour, local in hours.items() if local.year == year}
		bought = 0.0
		for hour, kwh in session.execute(
			select(StatsHour.hour, StatsHour.import_kwh)
			.where(StatsHour.hour >= _year_start(year), StatsHour.hour <= max(wanted))
			.order_by(StatsHour.hour.asc())
		):
			if hour in wanted:
				before[hour] = bought
			bought += kwh or 0.0
	return before


def store_year_import() -> None:
	"""Tell the price model what was bought so far this year."""
	year = datetime.now(ZoneInfo(settings.timezone)).year
	with SessionLocal() as session:
		bought = session.execute(
			select(func.coalesce(func.sum(StatsHour.import_kwh), 0.0)).where(StatsHour.hour >= _year_start(year))
		).scalar_one()
	tariff_service.set_year_import_kwh(year, float(bought))


def _samples():
	return select(
		PowerSnapshot.timestamp,
		PowerSnapshot.grid_power_w,
		PowerSnapshot.load_power_w,
		PowerSnapshot.pv_power_w,
		PowerSnapshot.meter_import_wh,
		PowerSnapshot.meter_export_wh,
		PowerSnapshot.battery_power_w,
	).order_by(PowerSnapshot.timestamp.asc())


def _fill_battery() -> None:
	"""Hours stored before the battery was counted get its numbers from their samples; the rest of them is not touched."""
	with SessionLocal() as session:
		rows = list(session.execute(select(StatsHour).where(StatsHour.battery_grid_kwh.is_(None))).scalars())
		if not rows:
			return
		hours = integrate(Sample(*row) for row in session.execute(_samples()))
		for row in rows:
			for name in _BATTERY_FIELDS:
				setattr(row, name, hours.get(row.hour, {}).get(name, 0.0))
		session.commit()


def _store_energy() -> None:
	"""Bring `stats_hours` up to the newest snapshot. The last stored hour was not over, so it is counted again."""
	with SessionLocal() as session:
		first = session.execute(select(func.max(StatsHour.hour))).scalar_one_or_none()
		query = _samples()
		if first is not None:
			# The sample before the hour reaches into it
			before = session.execute(
				select(func.max(PowerSnapshot.timestamp)).where(PowerSnapshot.timestamp < first)
			).scalar_one_or_none()
			query = query.where(PowerSnapshot.timestamp >= (before or first))
		hours = integrate(Sample(*row) for row in session.execute(query))
		for hour, energy in hours.items():
			if first is not None and hour < first:
				continue
			row = session.get(StatsHour, hour) if hour == first else None
			if row is None:
				row = StatsHour(hour=hour)
				session.add(row)
			for name, kwh in energy.items():
				setattr(row, name, kwh)
		session.commit()


def _store_car() -> None:
	"""Add what the car got. Apart from the rest: the charger may be away while the house is still measured."""
	with SessionLocal() as session:
		first = session.execute(select(func.max(StatsHour.hour)).where(StatsHour.car_kwh.is_not(None))).scalar_one_or_none()
		query = (
			select(PowerSnapshot.timestamp, PowerSnapshot.car_wh)
			.where(PowerSnapshot.car_wh.is_not(None))
			.order_by(PowerSnapshot.timestamp.asc())
		)
		if first is not None:
			# The reading before the hour reaches into it
			before = session.execute(
				select(func.max(PowerSnapshot.timestamp)).where(
					PowerSnapshot.timestamp < first, PowerSnapshot.car_wh.is_not(None)
				)
			).scalar_one_or_none()
			query = query.where(PowerSnapshot.timestamp >= (before or first))
		for hour, kwh in integrate_car((row[0], row[1]) for row in session.execute(query)).items():
			if first is not None and hour < first:
				continue
			row = session.get(StatsHour, hour)
			if row is None:
				row = StatsHour(hour=hour, **dict.fromkeys(_ENERGY_FIELDS, 0.0))
				session.add(row)
			row.car_kwh = kwh
		session.commit()


def _store_prices(periods: list[NetworkTariffPeriod]) -> None:
	"""Give the hours without a price the one they had. An hour whose price is not known yet is tried again later."""
	with SessionLocal() as session:
		rows = list(session.execute(select(StatsHour).where(StatsHour.import_price_ore.is_(None))).scalars())
		if not rows:
			return
		local_hours = {row.hour: _local(row.hour) for row in rows}
		spot = {
			timestamp.replace(tzinfo=None): float(price)
			for timestamp, price in session.execute(
				select(PricePoint.timestamp, PricePoint.price_ore_per_kwh).where(
					PricePoint.area == settings.price_area,
					PricePoint.timestamp >= min(local_hours.values()),
					PricePoint.timestamp <= max(local_hours.values()),
					PricePoint.source.not_ilike("dummy%"),
				)
			)
		}
		before = _bought_before(session, local_hours) if settings.tariff_electric_heating else None
		for row in rows:
			local = local_hours[row.hour]
			period = next((period for period in periods if period.covers(local.date())), None)
			if local not in spot or period is None:
				continue
			elafgift = tariff_service.elafgift_ore(before[row.hour], row.import_kwh) if before is not None else None
			tariff = tariff_service.total_tariff_ore_24h([period.hourly_ore[local.hour]], elafgift)[0]
			row.import_price_ore = (spot[local] + tariff) * float(settings.tariff_vat_factor)
			row.export_price_ore = export_price_ore(spot[local])
		session.commit()


async def refresh() -> None:
	async with _refresh_lock:
		await asyncio.to_thread(_store_energy)
		await asyncio.to_thread(_fill_battery)
		await asyncio.to_thread(_store_car)
		await asyncio.to_thread(store_year_import)
		periods = await tariff_service.get_network_tariff_periods()
		if periods:
			await asyncio.to_thread(_store_prices, periods)


def _summary(key: str, rows: list[StatsHour]) -> dict[str, object]:
	"""Totals in kWh and kr. Hours without a price count as energy only."""
	priced = [row for row in rows if row.import_price_ore is not None and row.export_price_ore is not None]
	paid = sum(row.import_kwh * row.import_price_ore for row in priced) / 100.0
	earned = sum(row.export_kwh * row.export_price_ore for row in priced) / 100.0
	without_battery = sum(
		row.no_battery_import_kwh * row.import_price_ore - row.no_battery_export_kwh * row.export_price_ore
		for row in priced
	) / 100.0
	without_solar = sum(row.load_kwh * row.import_price_ore for row in priced) / 100.0
	bought = sum(row.import_kwh for row in priced)
	measured = [row.car_kwh for row in rows if row.car_kwh is not None]
	# The car's part of the bill: what it got beyond what was bought in the hour came from the sun or the battery
	car_paid = sum(min(row.car_kwh or 0.0, row.import_kwh) * row.import_price_ore for row in priced) / 100.0
	battery_solar = sum(row.battery_solar_kwh or 0.0 for row in rows)
	battery_grid = sum(row.battery_grid_kwh or 0.0 for row in rows)
	battery_paid = sum(min(row.battery_grid_kwh or 0.0, row.import_kwh) * row.import_price_ore for row in priced) / 100.0
	return {
		"key": key,
		"import_kwh": round(sum(row.import_kwh for row in rows), 2),
		"export_kwh": round(sum(row.export_kwh for row in rows), 2),
		"load_kwh": round(sum(row.load_kwh for row in rows), 2),
		"pv_kwh": round(sum(row.pv_kwh for row in rows), 2),
		# What the battery was charged with, and what its part from the grid cost
		"battery_kwh": round(battery_solar + battery_grid, 2),
		"battery_solar_kwh": round(battery_solar, 2),
		"battery_grid_kwh": round(battery_grid, 2),
		"battery_bill_kr": round(battery_paid, 2),
		# None when no charger was measured
		"car_kwh": round(sum(measured), 2) if measured else None,
		"car_bill_kr": round(car_paid, 2) if measured else None,
		"earned_kr": round(earned, 2),
		# What the supplier bills. What is sold is paid out on its own
		"bill_kr": round(paid, 2),
		"net_kr": round(paid - earned, 2),
		# Against a house with neither panels nor battery
		"without_kr": round(without_solar, 2),
		"saved_kr": round(without_solar - (paid - earned), 2),
		"battery_saved_kr": round(without_battery - (paid - earned), 2),
		"solar_saved_kr": round(without_solar - without_battery, 2),
		"paid_price_kr": round(paid / bought, 4) if bought > 0.05 else None,
		"average_price_kr": round(sum(row.import_price_ore for row in priced) / len(priced) / 100.0, 4) if priced else None,
		"unpriced_hours": len(rows) - len(priced),
	}


def _today() -> date:
	return datetime.now(ZoneInfo(settings.timezone)).date()


def _forecast(by_month: dict[str, dict[date, list[StatsHour]]]) -> dict[str, object] | None:
	"""What the running month's figures may end at: the whole days so far, and the rest as the latest days were.

	On the careful side: of the last one and two weeks the dearer counts, and for what is good to have the poorer. A
	figure without enough whole days (the car, before its charger has been measured for a week) is left out.
	"""
	today = _today()
	key = today.strftime("%Y-%m")
	latest = [today - timedelta(days=back) for back in range(max(today.day, 15))]
	days = {}
	for day in latest:
		rows = by_month.get(day.strftime("%Y-%m"), {}).get(day)
		if rows and all(row.import_price_ore is not None for row in rows):
			days[day] = _summary(day.isoformat(), rows)
	days_after = calendar.monthrange(today.year, today.month)[1] - today.day
	forecast: dict[str, object] = {"key": key}
	for name, careful in _FORECAST_FIELDS.items():
		known = {day: summary[name] for day, summary in days.items() if summary[name] is not None}
		whole = [amount for day, amount in known.items() if day < today and day.month == today.month]
		if len(whole) < _FORECAST_DAYS:
			continue
		averages = []
		for count in (7, 14):
			amounts = [known[day] for day in latest[1:count + 1] if day in known]
			averages.append(sum(amounts) / len(amounts) if amounts else 0.0)
		daily = careful(averages)
		so_far = sum(whole) + known.get(today, 0.0)
		end = sum(whole) + max(known.get(today, 0.0), daily) + days_after * daily
		if end <= 0:
			continue
		if name.endswith("_kr"):
			step = 100 if end >= 1000 else 50 if careful is max or end >= 200 else 10
		else:
			step = 10 if end >= 100 else 1
		# Never less than there is already
		rounded = (math.ceil if careful is max else math.floor)(end / step) * step
		forecast[name] = rounded if rounded >= so_far else math.ceil(so_far)
	return forecast if len(forecast) > 1 else None


def _last_year(key: str, by_month: dict[str, dict[date, list[StatsHour]]]) -> dict[str, object] | None:
	"""The same month a year before, for the running month only as far as it has come; None without all of its days."""
	year, month = (int(part) for part in key.split("-"))
	days, before = by_month[key], by_month.get(f"{year - 1}-{month:02d}")
	if before is None:
		return None
	last_day = calendar.monthrange(year - 1, month)[1]
	until = (last_day, 23)
	if key == _today().strftime("%Y-%m"):
		newest = _local(days[max(days)][-1].hour)
		until = min(until, (newest.day, newest.hour))
	# Both must have been measured all the way
	if any(date(year - 1, month, day) not in before or date(year, month, day) not in days for day in range(1, until[0] + 1)):
		return None
	rows = [
		row for day_rows in before.values() for row in day_rows
		if ((local := _local(row.hour)).day, local.hour) <= until
	]
	summary = _summary(f"{year - 1}-{month:02d}", rows)
	if summary["unpriced_hours"]:
		return None
	return {name: summary[name] for name in ("key", "load_kwh", "bill_kr", "pv_kwh", "saved_kr")}


def report(month: str | None = None) -> dict[str, object]:
	"""Every month there is data for, and the days of one of them (the newest, when it is not one of them)."""
	by_month: dict[str, dict[date, list[StatsHour]]] = {}
	with SessionLocal() as session:
		for row in session.execute(select(StatsHour).order_by(StatsHour.hour.asc())).scalars():
			day = _local(row.hour).date()
			by_month.setdefault(day.strftime("%Y-%m"), {}).setdefault(day, []).append(row)
	if month not in by_month:
		month = max(by_month, default=None)
	return {
		"months": [
			{**_summary(key, [row for rows in days.values() for row in rows]), "last_year": _last_year(key, by_month)}
			for key, days in by_month.items()
		],
		"month": month,
		# The month that is not over, whose numbers are so far
		"running": _today().strftime("%Y-%m"),
		"forecast": _forecast(by_month),
		"days": [_summary(day.isoformat(), rows) for day, rows in by_month[month].items()] if month else [],
	}


async def month_report(month: str | None = None) -> dict[str, object]:
	await refresh()
	return await asyncio.to_thread(report, month)
