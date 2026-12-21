from __future__ import annotations

import itertools
from datetime import date, datetime, timedelta

import pytest

from powerbuddy.config import settings
from powerbuddy.models import PlanAction, PricePoint
from powerbuddy.services.optimizer import charge_hours_needed, carry_over_value_ore_per_kwh, hold_min_gain_ore
from powerbuddy.services.planner import DayPlanner, PlannerInput, SimulationInputs, is_winter_charge_floor

DAY = date(2026, 11, 20)
# Prices from a real winter day (kr/kWh incl. tariff and VAT).
WINTER_DAY_KR = [
    1.76, 1.79, 1.77, 1.76, 1.76, 1.86, 2.14, 2.47, 2.51, 2.48, 2.34, 2.17,
    2.09, 2.14, 2.26, 2.44, 2.49, 2.49, 2.47, 2.41, 2.30, 2.09, 2.03, 1.93,
]
EVENING_PROFILE = [
    0.6, 0.5, 0.5, 0.5, 0.5, 0.6, 0.9, 1.3, 1.2, 1.0, 0.9, 0.9,
    0.9, 0.9, 0.9, 1.0, 1.3, 1.6, 1.7, 1.5, 1.3, 1.1, 0.9, 0.7,
]


@pytest.fixture
def planner(monkeypatch):
    monkeypatch.setattr(settings, "objective_include_vat", False)
    planner = DayPlanner()
    monkeypatch.setattr(planner, "capacity_kwh", 13.8)
    monkeypatch.setattr(planner, "max_charge_kwh", 6.8)
    monkeypatch.setattr(planner, "charge_setpoint_w", 6800.0)
    monkeypatch.setattr(planner, "max_discharge_kwh", 6.8)
    monkeypatch.setattr(planner, "min_soc", 5.0)
    monkeypatch.setattr(planner, "max_soc", 100.0)
    return planner


def _points(kr_per_kwh: list[float], start_hour: int = 0) -> list[PricePoint]:
    midnight = datetime.combine(DAY, datetime.min.time())
    return [
        PricePoint(
            timestamp=midnight + timedelta(hours=start_hour + index), area="DK2",
            price_ore_per_kwh=price * 100.0, currency="DKK", source="elprisenligenu",
        )
        for index, price in enumerate(kr_per_kwh)
    ]


def _inputs(daily_kwh: float, pv: list[float] | None = None) -> SimulationInputs:
    total = sum(EVENING_PROFILE)
    return SimulationInputs(daily_kwh, tuple(v / total for v in EVENING_PROFILE), tuple(pv or [0.0] * 24))


def _objective(planner: DayPlanner, data: PlannerInput, actions: list[PlanAction]) -> float:
    simulation = planner.simulate(data.day, actions, data.start_soc, simulation_inputs=data.simulation_inputs)
    prices = {point.timestamp: point.price_ore_per_kwh for point in data.price_points}
    cost, soc = 0.0, data.start_soc
    for point in simulation:
        cost += planner._cost_ore(point.projected_grid_kwh, prices[point.timestamp])
        cost += abs(point.projected_soc - soc) * planner.capacity_kwh / 100.0 * planner.degradation_cost_ore_per_kwh
        soc = point.projected_soc
    carry = carry_over_value_ore_per_kwh(planner, data, data.price_points)
    return cost - (soc - planner.min_soc) / 100.0 * planner.capacity_kwh * carry


def test_battery_that_covers_the_day_runs_auto_without_holds(planner):
    data = PlannerInput(DAY, _points(WINTER_DAY_KR), start_soc=15.0, simulation_inputs=_inputs(12.0))

    actions = planner.plan(data)

    # A hold between two night charging hours keeps what was just bought; never by day.
    assert not [a.start_time.hour for a in actions if a.action == "hold" and a.start_time.hour >= 5]
    assert {a.start_time.hour for a in actions if a.action == "charge"} <= {0, 1, 2, 3, 4}


def test_short_battery_never_holds_in_expensive_hours(planner):
    data = PlannerInput(DAY, _points(WINTER_DAY_KR), start_soc=15.0, simulation_inputs=_inputs(20.0))

    actions = planner.plan(data)

    holds = [WINTER_DAY_KR[a.start_time.hour] for a in actions if a.action == "hold"]
    assert holds, "an evening-heavy day with a too-small battery should save energy for the peak"
    # Holds land in the cheap middle of the day, never among the ten priciest hours.
    assert max(holds) < sorted(WINTER_DAY_KR)[-10]
    for hour in (7, 8, 9, 15, 16, 17, 18, 19):
        assert actions[hour].action == "auto"


@pytest.mark.parametrize("start_soc", [5.0, 40.0, 90.0])
@pytest.mark.parametrize("pv", [None, [0, 0, 1.5, 3.0, 1.5, 0]])
def test_plan_matches_brute_force_optimum(planner, monkeypatch, start_soc, pv):
    monkeypatch.setattr(settings, "winter_cheap_charge_hours", 0)
    prices = [1.2, 2.6, 0.9, 2.4, 3.1, 1.5]
    pv_profile = [0.0] * 6 + [float(v) for v in (pv or [0] * 6)] + [0.0] * 12
    data = PlannerInput(
        DAY, _points(prices, start_hour=6), start_soc=start_soc, simulation_inputs=_inputs(30.0, pv_profile),
    )
    planned = planner.plan(data)

    def actions_for(choice: tuple[str, ...]) -> list[PlanAction]:
        return [
            PlanAction(
                date_key=DAY.isoformat(), start_time=point.timestamp, end_time=point.timestamp + timedelta(hours=1),
                action=mode, charge_power_w=planner.charge_setpoint_w if mode == "charge" else None,
            )
            for point, mode in zip(data.price_points, choice)
        ]

    def penalised(actions: list[PlanAction]) -> float:
        # The optimizer's own objective: real cost plus the hold threshold per held hour.
        return _objective(planner, data, actions) + hold_min_gain_ore() * sum(a.action == "hold" for a in actions)

    best = min(
        penalised(actions_for(choice))
        for choice in itertools.product(("auto", "hold", "charge"), repeat=len(prices))
    )
    # Tolerance covers the 0.25 % SOC grid.
    assert penalised(planned) <= best + 2.0


def test_carry_over_uses_next_day_prices_when_released(planner):
    today = _points([2.0] * 24)
    tomorrow = [
        PricePoint(
            timestamp=point.timestamp + timedelta(days=1), area="DK2", price_ore_per_kwh=50.0,
            currency="DKK", source="elprisenligenu",
        )
        for point in today
    ]
    data = PlannerInput(DAY, today, start_soc=50.0, next_day_price_points=tomorrow)
    expected = 50.0 * planner.charge_efficiency * planner.discharge_efficiency
    assert carry_over_value_ore_per_kwh(planner, data, today) == pytest.approx(expected)
    # Dummy/provisional next-day prices are ignored.
    for point in tomorrow:
        point.source = "dummy-future-fallback"
    assert carry_over_value_ore_per_kwh(planner, data, today) == pytest.approx(
        200.0 * planner.charge_efficiency * planner.discharge_efficiency
    )


def test_winter_floor_charges_the_cheapest_hours(planner):
    data = PlannerInput(DAY, _points(WINTER_DAY_KR), start_soc=15.0, simulation_inputs=_inputs(20.0))

    floor = {a.start_time.hour for a in planner.plan(data) if is_winter_charge_floor(a)}

    # 15 % to full is 11.7 kWh: two hours at 6.8 kW, in the two cheapest night hours.
    assert floor == {0, 3}


@pytest.mark.parametrize(("start_soc", "hours"), [(5.0, 3), (50.0, 2), (90.0, 1), (100.0, 0)])
def test_winter_floor_charges_only_the_hours_it_takes_to_fill_the_battery(planner, start_soc, hours):
    data = PlannerInput(DAY, _points(WINTER_DAY_KR), start_soc=start_soc, simulation_inputs=_inputs(20.0))

    floor = [a for a in planner.plan(data) if is_winter_charge_floor(a)]

    assert charge_hours_needed(planner, start_soc, 6) == hours
    assert 0 < len(floor) <= hours if hours else not floor
    assert all(a.start_time.hour < 5 for a in floor)


def test_winter_floor_never_charges_a_full_battery(planner):
    # The night is cheap enough that a fixed count of floor hours would charge on at 100 %.
    data = PlannerInput(DAY, _points(WINTER_DAY_KR), start_soc=60.0, simulation_inputs=_inputs(20.0))

    actions = planner.plan(data)
    simulation = planner.simulate(DAY, actions, 60.0, simulation_inputs=data.simulation_inputs)

    soc = 60.0
    for action, point in zip(actions, simulation):
        if action.action == "charge":
            assert soc < planner.max_soc - 0.5, f"{action.start_time:%H}: charges a full battery"
        soc = point.projected_soc


def test_full_battery_is_never_labelled_charge_outside_the_floor(planner):
    data = PlannerInput(DAY, _points(WINTER_DAY_KR), start_soc=15.0, simulation_inputs=_inputs(20.0))

    actions = planner.plan(data)

    assert all(a.action != "charge" or is_winter_charge_floor(a) for a in actions[5:])


def test_marginal_hold_in_an_expensive_hour_is_not_worth_the_forecast_risk(planner):
    # Remaining afternoon: the battery runs short, but 15:00 is only a few øre cheaper
    # than the peak it would save energy for.
    kr = [2.62, 2.68, 2.69, 2.72, 2.65, 2.39, 2.23, 2.06, 1.94]
    data = PlannerInput(DAY, _points(kr, start_hour=15), start_soc=45.0, simulation_inputs=_inputs(20.0))

    assert all(action.action == "auto" for action in planner.plan(data))


def test_sold_energy_is_worth_spot_less_the_fee_when_it_is_set(monkeypatch):
    monkeypatch.setattr(settings, "feed_in_tariff_ore", 25.0)
    monkeypatch.setattr(settings, "feed_in_spot_fee_ore", None)
    assert DayPlanner._cost_ore(-2.0, 80.0, 50.0) == -50.0
    monkeypatch.setattr(settings, "feed_in_spot_fee_ore", 6.0)
    assert DayPlanner._cost_ore(-2.0, 80.0, 50.0) == -148.0


def test_a_hold_does_not_sell_the_sun_the_inverter_stores(planner, monkeypatch):
    assert planner.step("hold", 50.0, -2.0, 1.0) == planner.step("auto", 50.0, -2.0, 1.0)
    assert planner.step("hold", 50.0, 2.0, 1.0) == (50.0, 2.0)
    # Dear hours with sun first: no hold is planned to sell it, since the battery would take it anyway
    monkeypatch.setattr(settings, "feed_in_spot_fee_ore", 6.0)
    pv = [0.0] * 9 + [4.0] * 7 + [0.0] * 8
    prices = [1.0] * 9 + [4.0] * 3 + [0.5] * 12
    data = PlannerInput(date(2026, 7, 1), _points(prices), start_soc=30.0, simulation_inputs=_inputs(12.0, pv))
    assert not [a for a in planner.plan(data) if a.action == "hold" and 9 <= a.start_time.hour < 16]
