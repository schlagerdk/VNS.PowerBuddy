"""What the electricity came to: bought and sold energy per hour, day and month, and what battery and panels saved.

Every hour is integrated from the power snapshots and kept in `stats_hours` with the price it had, so a later change
of tariff, tax or supplier markup does not change what is already paid. Prices follow the one price model
(`tariff_service.total_tariff_ore_24h`). With electric heating, each hour's elafgift follows what was bought earlier in
the same calendar year, and the year so far is what the planner prices with.
"""
from __future__ import annotations

import asyncio
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import func, select

from powerbuddy.config import settings
from powerbuddy.database import SessionLocal
from powerbuddy.models import PowerSnapshot, PricePoint, StatsHour
from powerbuddy.services.tariff import NetworkTariffPeriod, export_price_ore, tariff_service

# Snapshots come every 5 minutes. After a longer pause the last reading does not say what happened since.
_MAX_SAMPLE_GAP = timedelta(minutes=10)
_HOUR = timedelta(hours=1)
_ENERGY_FIELDS = ("import_kwh", "export_kwh", "load_kwh", "pv_kwh", "no_battery_import_kwh", "no_battery_export_kwh")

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
			}
		start = current.timestamp
		end = start + span
		while start < end:
			stop = min(end, start.replace(minute=0, second=0, microsecond=0) + _HOUR)
			add(start, (stop - start) / span, energy)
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


def _store_energy() -> None:
	"""Bring `stats_hours` up to the newest snapshot. The last stored hour was not over, so it is counted again."""
	with SessionLocal() as session:
		first = session.execute(select(func.max(StatsHour.hour))).scalar_one_or_none()
		query = select(
			PowerSnapshot.timestamp,
			PowerSnapshot.grid_power_w,
			PowerSnapshot.load_power_w,
			PowerSnapshot.pv_power_w,
			PowerSnapshot.meter_import_wh,
			PowerSnapshot.meter_export_wh,
		).order_by(PowerSnapshot.timestamp.asc())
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
	return {
		"key": key,
		"import_kwh": round(sum(row.import_kwh for row in rows), 2),
		"export_kwh": round(sum(row.export_kwh for row in rows), 2),
		"load_kwh": round(sum(row.load_kwh for row in rows), 2),
		"pv_kwh": round(sum(row.pv_kwh for row in rows), 2),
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
		"months": [_summary(key, [row for rows in days.values() for row in rows]) for key, days in by_month.items()],
		"month": month,
		"days": [_summary(day.isoformat(), rows) for day, rows in by_month[month].items()] if month else [],
	}


async def month_report(month: str | None = None) -> dict[str, object]:
	await refresh()
	return await asyncio.to_thread(report, month)
