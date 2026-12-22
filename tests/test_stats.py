from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from powerbuddy import main
from powerbuddy.config import settings
from powerbuddy.database import Base
from powerbuddy.models import PowerSnapshot, PricePoint, StatsHour
from powerbuddy.services import stats
from powerbuddy.services.inverter import FroniusClient
from powerbuddy.services.stats import Sample, integrate
from powerbuddy.services.tariff import NetworkTariffPeriod, TariffService, tariff_service

NOON = datetime(2026, 7, 1, 12)


def _every_five_minutes(start: datetime, hours: float, **power) -> list[Sample]:
	return [Sample(start + timedelta(minutes=5 * step), **power) for step in range(int(hours * 12) + 1)]


@pytest.fixture
def database(monkeypatch, tmp_path):
	engine = create_engine(f"sqlite:///{tmp_path / 'test.db'}")
	Base.metadata.create_all(engine)
	session = sessionmaker(bind=engine, expire_on_commit=False)
	monkeypatch.setattr(stats, "SessionLocal", session)
	for name, value in (
		("price_area", "DK2"),
		("timezone", "Europe/Copenhagen"),
		("tariff_vat_factor", 1.25),
		("tariff_energinet_ore", 10.0),
		("tariff_elafgift_ore", 1.0),
		("price_supplier_markup_ore", 9.0),
		("feed_in_tariff_ore", 25.0),
		("feed_in_spot_fee_ore", None),
	):
		monkeypatch.setattr(settings, name, value)

	async def periods():
		return [
			NetworkTariffPeriod(date(2026, 10, 1), date(2027, 1, 1), [80.0] * 24),
			NetworkTariffPeriod(date(2026, 4, 1), date(2026, 10, 1), [30.0] * 24),
		]

	monkeypatch.setattr(tariff_service, "get_network_tariff_periods", periods)
	# The statistics tell the shared price model what was bought this year
	monkeypatch.setattr(tariff_service, "_year_import", tariff_service._year_import)
	return session


def _store(session, samples: list[Sample], prices: dict[datetime, float]) -> None:
	with session() as open_session:
		for sample in samples:
			open_session.add(PowerSnapshot(
				timestamp=sample.timestamp, grid_power_w=sample.grid_w, load_power_w=sample.load_w,
				pv_power_w=sample.pv_w, meter_import_wh=sample.meter_import_wh, meter_export_wh=sample.meter_export_wh,
			))
		for hour, price in prices.items():
			open_session.add(PricePoint(timestamp=hour, area="DK2", price_ore_per_kwh=price, source="test"))
		open_session.commit()


def test_an_hour_is_the_power_over_time():
	hours = integrate(_every_five_minutes(NOON, 1, grid_w=2000.0, load_w=3000.0, pv_w=500.0))
	assert list(hours) == [NOON]
	assert hours[NOON] == pytest.approx({
		"import_kwh": 2.0, "export_kwh": 0.0, "load_kwh": 3.0, "pv_kwh": 0.5,
		"no_battery_import_kwh": 2.5, "no_battery_export_kwh": 0.0,
	})


def test_a_pause_in_the_samples_is_not_counted_as_power():
	samples = [Sample(NOON, 6000.0, 6000.0, 0.0), Sample(NOON + timedelta(hours=5), 0.0, 0.0, 0.0)]
	hours = integrate(samples)
	assert sum(hour["import_kwh"] for hour in hours.values()) == pytest.approx(1.0)


def test_the_meter_decides_what_was_bought_and_covers_a_pause():
	samples = [
		Sample(NOON, 1000.0, 1000.0, 0.0, 5000.0, 100.0),
		Sample(NOON + timedelta(minutes=5), 1000.0, 1000.0, 0.0, 5200.0, 100.0),
		Sample(NOON + timedelta(hours=2, minutes=5), 0.0, 0.0, 0.0, 9200.0, 100.0),
	]
	hours = integrate(samples)
	assert sum(hour["import_kwh"] for hour in hours.values()) == pytest.approx(4.2)
	# Spread over the pause, and the battery gets no credit for what the samples missed
	assert hours[NOON + timedelta(hours=1)]["import_kwh"] == pytest.approx(2.0)
	assert sum(hour["no_battery_import_kwh"] for hour in hours.values()) == pytest.approx(4.2)


def test_a_new_meter_that_starts_over_falls_back_to_the_samples():
	hours = integrate([
		Sample(NOON, 1200.0, 1200.0, 0.0, 5000.0, 100.0),
		Sample(NOON + timedelta(minutes=5), 0.0, 0.0, 0.0, 10.0, 0.0),
	])
	assert hours[NOON]["import_kwh"] == pytest.approx(0.1)


def test_bill_and_savings(database):
	# 14:00 local: 4 kW used, 1 kW sun, 2 kW from the battery, 1 kW bought. 15:00: 3 kW sun, 1 kW used, 2 kW sold.
	samples = (
		_every_five_minutes(NOON, 1, grid_w=1000.0, load_w=4000.0, pv_w=1000.0)[:-1]
		+ _every_five_minutes(NOON + timedelta(hours=1), 1, grid_w=-2000.0, load_w=1000.0, pv_w=3000.0)
	)
	_store(database, samples, {datetime(2026, 7, 1, 14): 110.0, datetime(2026, 7, 1, 15): 30.0})
	report = asyncio.run(stats.month_report())
	day = report["days"][0]
	assert (report["month"], day["key"]) == ("2026-07", "2026-07-01")
	# (110 + 30 + 20) * 1.25 = 200 øre and (30 + 30 + 20) * 1.25 = 100 øre
	assert (day["bill_kr"], day["earned_kr"], day["net_kr"]) == (2.0, 0.5, 1.5)
	assert day["battery_saved_kr"] == pytest.approx(3 * 2.0 - 0.5 - 1.5)
	assert day["solar_saved_kr"] == pytest.approx((4 * 2.0 + 1.0) - (3 * 2.0 - 0.5))
	# 5 kWh used, had there been neither panels nor battery
	assert (day["without_kr"], day["saved_kr"]) == (4 * 2.0 + 1.0, 9.0 - 1.5)
	assert (day["paid_price_kr"], day["average_price_kr"]) == (2.0, 1.5)


def test_sold_energy_is_paid_at_spot_less_the_fee(database, monkeypatch):
	monkeypatch.setattr(settings, "feed_in_spot_fee_ore", 6.0)
	samples = _every_five_minutes(NOON, 1, grid_w=-2000.0, load_w=1000.0, pv_w=3000.0)
	_store(database, samples, {datetime(2026, 7, 1, 14): 86.0})
	assert asyncio.run(stats.month_report())["days"][0]["earned_kr"] == 1.6


def test_an_hour_keeps_its_price_and_takes_the_tariff_of_its_day(database, monkeypatch):
	summer, winter = datetime(2026, 9, 30, 12), datetime(2026, 10, 1, 12)
	power = {"grid_w": 1000.0, "load_w": 1000.0, "pv_w": 0.0}
	_store(
		database,
		_every_five_minutes(summer, 1, **power) + _every_five_minutes(winter, 1, **power),
		{datetime(2026, 9, 30, 14): 50.0, datetime(2026, 10, 1, 14): 50.0},
	)
	first = asyncio.run(stats.month_report("2026-09"))["months"]
	assert [month["paid_price_kr"] for month in first] == [1.25, 1.875]
	monkeypatch.setattr(settings, "tariff_elafgift_ore", 72.7)
	assert asyncio.run(stats.month_report("2026-09"))["months"] == first


def _electric_heating(monkeypatch, threshold_kwh: float) -> None:
	monkeypatch.setattr(settings, "tariff_electric_heating", True)
	monkeypatch.setattr(settings, "tariff_electric_heating_threshold_kwh", threshold_kwh)
	monkeypatch.setattr(settings, "tariff_electric_heating_elafgift_ore", 0.8)
	monkeypatch.setattr(settings, "tariff_elafgift_ore", 72.7)


def test_with_electric_heating_what_is_bought_over_the_threshold_pays_the_reduced_tax(database, monkeypatch):
	_electric_heating(monkeypatch, 1.5)
	# Three hours of 1 kWh: the second crosses the threshold halfway
	_store(
		database,
		_every_five_minutes(NOON, 3, grid_w=1000.0, load_w=1000.0, pv_w=0.0),
		{datetime(2026, 7, 1, 14 + hour): 50.0 for hour in range(3)},
	)
	asyncio.run(stats.month_report())
	with database() as session:
		prices = [session.get(StatsHour, NOON + timedelta(hours=hour)).import_price_ore for hour in range(3)]
	# spot 50 + network 30 + Energinet 10 + markup 9, and the tax, with VAT
	assert prices == pytest.approx([(99 + 72.7) * 1.25, (99 + (72.7 + 0.8) / 2) * 1.25, (99 + 0.8) * 1.25])


def test_the_threshold_starts_over_on_new_year(database, monkeypatch):
	_electric_heating(monkeypatch, 1.5)
	# 2 kWh on New Year's Eve (local time), then 1 kWh after midnight
	start = datetime(2026, 12, 31, 21)
	_store(
		database,
		_every_five_minutes(start, 3, grid_w=1000.0, load_w=1000.0, pv_w=0.0),
		{datetime(2026, 12, 31, 22): 50.0, datetime(2026, 12, 31, 23): 50.0, datetime(2027, 1, 1): 50.0},
	)
	periods = [NetworkTariffPeriod(date(2026, 10, 1), date(2028, 1, 1), [80.0] * 24)]

	async def both_years():
		return periods

	monkeypatch.setattr(tariff_service, "get_network_tariff_periods", both_years)
	asyncio.run(stats.month_report())
	with database() as session:
		new_year = session.get(StatsHour, datetime(2026, 12, 31, 23)).import_price_ore
	assert new_year == pytest.approx((149 + 72.7) * 1.25)


def test_the_planner_prices_with_the_tax_paid_now(monkeypatch):
	_electric_heating(monkeypatch, 4000.0)
	monkeypatch.setattr(settings, "tariff_energinet_ore", 10.0)
	monkeypatch.setattr(settings, "price_supplier_markup_ore", 9.0)
	monkeypatch.setattr(tariff_service, "_year_import", (0, 0.0))
	year = datetime.now().year
	assert tariff_service.total_tariff_ore_24h([30.0])[0] == pytest.approx(49 + 72.7)
	tariff_service.set_year_import_kwh(year, 4200.0)
	assert tariff_service.total_tariff_ore_24h([30.0])[0] == pytest.approx(49 + 0.8)
	# Last year's purchases do not count
	tariff_service.set_year_import_kwh(year - 1, 4200.0)
	assert tariff_service.elafgift_ore() == 72.7
	monkeypatch.setattr(settings, "tariff_electric_heating", False)
	assert tariff_service.elafgift_ore(5000.0, 1.0) == 72.7


def test_new_samples_are_added_to_the_hour_that_was_not_over(database):
	power = {"grid_w": 1000.0, "load_w": 1000.0, "pv_w": 0.0}
	samples = _every_five_minutes(NOON, 2, **power)
	_store(database, samples[:7], {})
	assert asyncio.run(stats.month_report())["months"][0]["import_kwh"] == 0.5
	_store(database, samples[7:], {datetime(2026, 7, 1, 14): 50.0, datetime(2026, 7, 1, 15): 50.0})
	month = asyncio.run(stats.month_report())["months"][0]
	assert (month["import_kwh"], month["unpriced_hours"]) == (2.0, 0)


def test_the_night_the_clock_goes_back_has_25_hours(database):
	start = datetime(2026, 10, 24, 22)
	prices = {datetime(2026, 10, 25) + timedelta(hours=hour): 50.0 for hour in range(24)}
	_store(database, _every_five_minutes(start, 25, grid_w=1000.0, load_w=1000.0, pv_w=0.0), prices)
	days = asyncio.run(stats.month_report())["days"]
	assert [(day["key"], day["import_kwh"], day["unpriced_hours"]) for day in days] == [("2026-10-25", 25.0, 0)]


def test_without_tariffs_the_hours_wait_for_their_price(database, monkeypatch):
	async def unavailable():
		return None

	monkeypatch.setattr(tariff_service, "get_network_tariff_periods", unavailable)
	_store(database, _every_five_minutes(NOON, 1, grid_w=1000.0, load_w=1000.0, pv_w=0.0), {datetime(2026, 7, 1, 14): 50.0})
	month = asyncio.run(stats.month_report())["months"][0]
	assert (month["import_kwh"], month["bill_kr"], month["unpriced_hours"]) == (1.0, 0.0, 1)
	with database() as session:
		assert session.get(StatsHour, NOON).import_price_ore is None


def test_no_data_yet(database):
	assert asyncio.run(stats.month_report("2026-07")) == {"months": [], "month": None, "days": []}


def test_a_tariff_covers_its_days_only():
	period = NetworkTariffPeriod(date(2026, 4, 1), date(2026, 10, 1), [1.0] * 24)
	assert [period.covers(day) for day in (date(2026, 3, 31), date(2026, 4, 1), date(2026, 9, 30), date(2026, 10, 1))] == [
		False, True, True, False,
	]


def test_earlier_tariffs_are_read_from_the_price_list(monkeypatch):
	record = {"ValidFrom": "2026-04-01T00:00:00", "ValidTo": None, **{f"Price{hour}": 0.1 for hour in range(1, 25)}}
	asked = []

	def answer(request):
		asked.append(request)
		return httpx.Response(200, json={"records": [record]})

	transport = httpx.MockTransport(answer)
	client = httpx.AsyncClient
	monkeypatch.setattr(httpx, "AsyncClient", lambda **options: client(transport=transport, **options))
	service = TariffService()
	service._manual_network_override = None

	async def both():
		return await asyncio.gather(service.get_network_tariff_periods(), service.get_network_tariff_periods())

	periods, _ = asyncio.run(both())
	assert (periods[0].valid_from, periods[0].valid_to) == (date(2026, 4, 1), date.max)
	assert periods[0].hourly_ore == pytest.approx([10.0] * 24)
	# The plan's tariff comes from the same answer
	assert asyncio.run(service.get_network_tariff_24h()) == periods[0].hourly_ore
	assert len(asked) == 1


def test_a_refused_price_list_is_not_asked_again_at_once(monkeypatch):
	asked = []

	def refuse(request):
		asked.append(request)
		return httpx.Response(429)

	client = httpx.AsyncClient
	monkeypatch.setattr(httpx, "AsyncClient", lambda **options: client(transport=httpx.MockTransport(refuse), **options))
	service = TariffService()
	service._manual_network_override = None
	assert [asyncio.run(service.get_network_tariff_periods()) for _ in range(2)] == [None, None]
	assert len(asked) == 1
	# Yesterday's are used until new ones can be fetched
	service._cached_periods = [NetworkTariffPeriod(date.min, date.max, [1.0] * 24)]
	assert asyncio.run(service.get_network_tariff_periods()) == service._cached_periods


def test_the_grid_meter_is_read_not_one_inside_the_house(monkeypatch):
	def meter(location, bought, sold):
		return {
			"Meter_Location_Current": location,
			"EnergyReal_WAC_Plus_Absolute": bought,
			"EnergyReal_WAC_Minus_Absolute": sold,
		}

	inverter = FroniusClient("http://inverter.example.com/solar_api/v1/GetPowerFlowRealtimeData.fcgi")
	answers = [{"Body": {"Data": {"0": meter(1.0, 5.0, 6.0), "1": meter(0.0, 100.0, 20.0)}}}, {"Body": {"Data": {}}}, None]

	async def answer(path, timeout_seconds=5):
		return answers.pop(0)

	monkeypatch.setattr(inverter, "_get_fronius_json", answer)
	assert [asyncio.run(inverter.get_meter_counters_wh()) for _ in range(3)] == [(100.0, 20.0), None, None]


def test_the_numbers_need_a_login_and_the_page_does_not(database, monkeypatch):
	http = TestClient(main.app)
	monkeypatch.setattr(main, "_dashboard_is_authorized", lambda request: False)
	assert http.get("/powerbuddy/stats/data").status_code == 401
	page = http.get("/powerbuddy/stats")
	assert page.status_code == 200
	assert "{{" not in page.text and "window.PB_I18N" in page.text
	# The same header and menu as the dashboard
	for part in ("pbHeaderMenuButton", "pbHomeButton", "pbSettingsModal", "pbUpdateConfirmModal", "pullRefreshIndicator"):
		assert page.text.count(f'id="{part}"') == 1
	monkeypatch.setattr(main, "_dashboard_is_authorized", lambda request: True)
	assert http.get("/powerbuddy/stats/data").json()["months"] == []


def test_the_pages_cannot_be_zoomed_on_a_phone():
	static = Path(main.__file__).parent / "static"
	for name in ("powerbuddy", "stats"):
		assert "user-scalable=no" in (static / f"{name}.html").read_text(encoding="utf-8")
		assert "touch-action: pan-x pan-y;" in (static / "css" / f"{name}.css").read_text(encoding="utf-8")


def test_embed_mode_keeps_the_whole_dashboard():
	html = '<html lang="da"><body class=""><div class="page"><div class="header"></div><div class="chart-container" id="priceChart" data-overview-mode="0">'
	embedded = main._dashboard_apply_mode_state(html, "embed")
	assert '<html class="embed-mode" lang="da">' in embedded
	assert '<div class="header">' in embedded
	compact = main._dashboard_apply_mode_state(html, "compact")
	assert '<html class="embed-mode compact-mode" lang="da">' in compact
	assert '<div class="header">' in compact and 'id="priceChart"' in compact
	assert '<html class="embed-mode figures-mode" lang="da">' in main._dashboard_apply_mode_state(html, "figures")
	assert "embed-mode" not in main._dashboard_apply_mode_state(html, "")
	assert '<div class="header">' not in main._dashboard_apply_mode_state(html, "overview")
