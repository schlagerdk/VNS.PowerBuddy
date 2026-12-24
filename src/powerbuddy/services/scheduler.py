from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy import select

from powerbuddy.config import settings
from powerbuddy.database import SessionLocal
from powerbuddy.models import PlanAction, PlannerKPI, PowerSnapshot
from powerbuddy.repositories import KPIRepository, PlanRepository, PowerRepository, PriceRepository, SimulationRepository
from powerbuddy.services import charger, stats
from powerbuddy.services.inverter import get_inverter_client
from powerbuddy.services.optimizer import released_next_day_prices
from powerbuddy.services.plan_processing import PreparedPlan
from powerbuddy.services.planner import DayPlanner, PlannerInput
from powerbuddy.services.claude_planner import (
    ProposalRejected,
    _evaluate_locally,
    claude_action_signatures,
    reconcile_outcome,
    select_plan_with_claude,
)
from powerbuddy.services.pricing import PricePoint, get_price_provider
from powerbuddy.services.tariff import tariff_service
from powerbuddy.services.weather import weather_forecast_service

logger = logging.getLogger(__name__)

# A stored plan is checked against a fresh one at most this often
_STALE_CHECK_INTERVAL = timedelta(minutes=30)


class PowerBuddyScheduler:
    def __init__(self) -> None:
        self.scheduler = AsyncIOScheduler(timezone=settings.timezone)
        self.price_provider = get_price_provider()
        self.inverter_client = get_inverter_client()
        self.planner = DayPlanner()
        self._execution_enabled = bool(settings.execution_enabled)
        self._last_solar_replan_at: datetime | None = None
        self._last_intraday_replan_at: datetime | None = None
        self._last_executed_signature: tuple[str, str, str] | None = None
        self._last_executed_at: datetime | None = None
        self._last_stale_check_at: datetime | None = None
        # True once the battery has helped the car down to its limit
        self._car_limit_reached = False

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    async def _fetch_soc(self) -> float:
        try:
            realtime = await self.inverter_client.get_realtime()
            return realtime.battery_soc
        except Exception:
            return PowerRepository.get_latest_battery_soc() or 85.0

    async def _resolve_start_soc_for_day(self, day: date) -> float:
        """Return the expected battery SOC at the start of 'day' (local midnight 00:00).

        For today or past: returns live SOC.
        For future days: simulates plans day-by-day from now until target day, so
        each day starts from the prior day's projected end-of-day SOC.
        """
        today = date.today()
        live_soc = await self._fetch_soc()

        if day <= today:
            return live_soc

        tz = ZoneInfo(settings.timezone)
        now_local = datetime.now(tz).replace(tzinfo=None)
        now_local_hour = now_local.replace(minute=0, second=0, microsecond=0)
        projected_soc = max(float(settings.battery_min_soc), min(100.0, float(live_soc)))

        cursor_day = today
        while cursor_day < day:
            day_actions = PlanRepository.get_plan(cursor_day.isoformat())
            day_actions = self._dedupe_effective_actions(day_actions)
            if not day_actions:
                break

            if cursor_day == today:
                day_actions = [
                    a for a in day_actions
                    if self._naive_ts(a.end_time) > now_local_hour
                ]

            if not day_actions:
                cursor_day += timedelta(days=1)
                continue

            try:
                weather_factors = await weather_forecast_service.get_hourly_pv_factor_24h(cursor_day)
                simulation = self.planner.simulate(
                    cursor_day,
                    day_actions,
                    start_soc=projected_soc,
                    pv_weather_factor_24h=weather_factors,
                    simulation_start_time=now_local if cursor_day == today else None,
                )
                if simulation:
                    projected_soc = max(
                        float(settings.battery_min_soc),
                        min(100.0, float(simulation[-1].projected_soc)),
                    )
            except Exception:
                break

            cursor_day += timedelta(days=1)

        return projected_soc

    def is_execution_enabled(self) -> bool:
        return bool(self._execution_enabled)

    def execution_mode(self) -> str:
        return "active" if self._execution_enabled else "paused"

    async def pause_execution(self) -> bool:
        """Pause inverter dispatch only and immediately relax control to auto mode."""
        self._execution_enabled = False
        self._last_executed_signature = None
        self._last_executed_at = None
        try:
            return await self.inverter_client.apply_action("auto", charge_power_w=None)
        except Exception:
            return False

    async def start_execution(self) -> None:
        """Resume inverter dispatch and immediately apply the currently active plan action."""
        self._execution_enabled = True
        self._last_executed_signature = None
        self._last_executed_at = None
        await self.execute_current_plan_action()

    @staticmethod
    def _has_full_hourly_price_shape(prices: list[PricePoint]) -> bool:
        return len({
            (point.timestamp.replace(tzinfo=None) if point.timestamp.tzinfo else point.timestamp).hour
            for point in prices
        }) >= 24

    @staticmethod
    def _build_dummy_prices_for_day(day: date, source: str = "dummy-future-fallback") -> list[PricePoint]:
        return [
            PricePoint(
                timestamp=datetime.combine(day, datetime.min.time()) + timedelta(hours=hour),
                area=settings.price_area,
                price_ore_per_kwh=0.0,
                currency="DKK",
                source=source,
            )
            for hour in range(24)
        ]

    async def _ensure_dummy_future_prices_if_needed(self, day: date, now: datetime) -> bool:
        if not settings.allow_dummy_prices:
            return False
        tomorrow = now.date() + timedelta(days=1)
        if day != tomorrow:
            return False
        if now.hour < 14:
            return False

        prices = PriceRepository.get_by_day(day, settings.price_area)
        if self._has_full_hourly_price_shape(prices):
            return False

        dummy_prices = self._build_dummy_prices_for_day(day)
        PriceRepository.upsert_prices(dummy_prices)
        logger.warning(
            "Created dummy zero-price fallback for %s after 14:00 because real day-ahead prices are still unavailable; they will be replaced automatically when published",
            day,
        )
        return True

    async def _plan_and_simulate(self, day: date, prices: list[PricePoint], soc: float, lock_hours: int = 0) -> None:
        tz = ZoneInfo(settings.timezone)
        now_local = datetime.now(tz).replace(tzinfo=None)
        now_local_hour = now_local.replace(minute=0, second=0, microsecond=0)
        planning_start = now_local_hour if day == now_local_hour.date() else None
        lock_end = None
        if planning_start is not None and lock_hours > 0:
            lock_end = planning_start + timedelta(hours=max(0, int(lock_hours)))

        day_key = day.isoformat()
        manual_overrides: list[PlanAction] = []
        frozen_actions: list[PlanAction] = []

        data = await self._planner_input(day, prices, soc, planning_start, now_local)
        weather_factors = data.pv_weather_factor_24h
        prepared: dict[int, tuple[list[PlanAction], PreparedPlan]] = {}
        context_refreshed = False

        def prepare(raw_actions: list[PlanAction]) -> PreparedPlan:
            nonlocal context_refreshed
            if not context_refreshed:
                existing = PlanRepository.get_plan(day_key)
                manual_overrides.extend(action for action in existing if action.is_manual_override)
                if planning_start is not None:
                    freeze_boundary = lock_end if lock_end is not None else planning_start
                    for action in existing:
                        if action.is_manual_override or self._naive_ts(action.end_time) > freeze_boundary:
                            continue
                        frozen_actions.append(PlanAction(
                            date_key=action.date_key,
                            start_time=action.start_time,
                            end_time=action.end_time,
                            action=action.action,
                            charge_power_w=action.charge_power_w,
                            target_soc=action.target_soc,
                            reason=action.reason,
                            is_manual_override=False,
                        ))
                data.locally_protected_actions = manual_overrides + frozen_actions
                context_refreshed = True
            cached = prepared.get(id(raw_actions))
            if cached is not None and cached[0] is raw_actions:
                return cached[1]
            effective = self._dedupe_effective_actions(manual_overrides + frozen_actions + raw_actions)
            actions_to_store = [action for action in effective if not action.is_manual_override]
            final_actions = self._dedupe_effective_actions(manual_overrides + actions_to_store)
            simulation_actions = final_actions
            if planning_start is not None:
                simulation_actions = [
                    action for action in final_actions
                    if self._naive_ts(action.end_time) > planning_start
                ]
            result = PreparedPlan(
                actions_to_store=actions_to_store,
                simulation_actions=simulation_actions,
            )
            prepared[id(raw_actions)] = (raw_actions, result)
            return result

        selection = await select_plan_with_claude(
            self.planner, data, lambda actions: prepare(actions).simulation_actions
        )
        selected = prepare(selection.planned_actions)
        claude_actions = claude_action_signatures(selection.planned_actions)
        PlanRepository.replace_plan(day_key, selected.actions_to_store)
        final_actions = self._dedupe_effective_actions(PlanRepository.get_plan(day_key))
        reconcile_outcome(day, claude_actions, final_actions)
        actions_for_simulation = selection.comparison_actions
        simulation = (
            self.planner.simulate(
                day, actions_for_simulation, soc, pv_weather_factor_24h=weather_factors,
                simulation_inputs=data.simulation_inputs, simulation_start_time=data.simulation_start_time,
            )
            if actions_for_simulation
            else []
        )
        SimulationRepository.replace_points(day_key, simulation)

    async def _planner_input(
        self, day: date, prices: list[PricePoint], soc: float, planning_start: datetime | None, now_local: datetime,
    ) -> PlannerInput:
        network_tariff = await tariff_service.get_network_tariff_24h()
        return PlannerInput(
            day=day,
            price_points=prices,
            start_soc=soc,
            planning_start_time=planning_start,
            tariff_ore_per_hour=tariff_service.total_tariff_ore_24h(network_tariff),
            pv_weather_factor_24h=await weather_forecast_service.get_hourly_pv_factor_24h(day),
            locally_protected_actions=[],
            simulation_start_time=now_local if planning_start is not None else None,
            next_day_price_points=released_next_day_prices(day),
        )

    async def replan_if_stale(self, day: date) -> bool:
        """Re-plan ``day`` when its stored plan is clearly dearer than a fresh plan from today's data.

        A plan is otherwise only made again when prices change, so a plan made hours ago
        keeps decisions that the newer consumption forecast or start SOC no longer support.
        Days with a manual override, and days on dummy prices, are left as they are.
        """
        tz = ZoneInfo(settings.timezone)
        now_local = datetime.now(tz).replace(tzinfo=None)
        if day < now_local.date():
            return False
        prices = PriceRepository.get_by_day(day, settings.price_area)
        if not prices or any(str(point.source).startswith("dummy") for point in prices):
            return False
        stored = self._dedupe_effective_actions(PlanRepository.get_plan(day.isoformat()))
        if not stored or any(action.is_manual_override for action in stored):
            return False

        planning_start = None
        if day == now_local.date():
            planning_start = now_local.replace(minute=0, second=0, microsecond=0)
            stored = [action for action in stored if self._naive_ts(action.end_time) > planning_start]
            soc = await self._fetch_soc()
        else:
            soc = await self._resolve_start_soc_for_day(day)
        if not stored:
            return False

        data = await self._planner_input(day, prices, soc, planning_start, now_local)
        data.simulation_inputs = self.planner.capture_simulation_inputs(day)
        fresh = self.planner.plan(data)
        try:
            stored_cost = _evaluate_locally(self.planner, data, stored).cost_ore
            fresh_cost = _evaluate_locally(self.planner, data, fresh).cost_ore
        except ProposalRejected as exc:
            # Not comparable hour by hour (a half-hour plan, a changed day); left to the price checks
            logger.debug("Plan for %s not compared with a fresh plan: %s", day, exc)
            return False
        saving = stored_cost - fresh_cost
        if saving < float(settings.replan_min_saving_ore):
            return False
        logger.info("Plan for %s is %.0f øre dearer than a fresh plan from current data; re-planning", day, saving)
        await self._plan_and_simulate(day, prices, soc)
        return True

    async def _replan_stale_days(self, days: list[date], skip: set[date]) -> None:
        now = datetime.now()
        last = getattr(self, "_last_stale_check_at", None)
        if last is not None and now - last < _STALE_CHECK_INTERVAL:
            return
        self._last_stale_check_at = now
        for day in days:
            if day in skip:
                continue
            try:
                await self.replan_if_stale(day)
            except Exception:
                logger.exception("Checking the plan for %s against a fresh plan failed", day)

    @staticmethod
    def _naive_ts(ts: datetime) -> datetime:
        return ts.replace(tzinfo=None) if ts.tzinfo else ts

    @classmethod
    def _dedupe_effective_actions(cls, actions: list[PlanAction]) -> list[PlanAction]:
        ordered = sorted(
            enumerate(actions),
            key=lambda item: (not item[1].is_manual_override, -(item[1].id or 0), item[0]),
        )
        boundaries_set: set[datetime] = set()
        for action in actions:
            start = cls._naive_ts(action.start_time)
            end = cls._naive_ts(action.end_time)
            boundaries_set.update((start, end))
            next_hour = start.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
            while next_hour < end:
                boundaries_set.add(next_hour)
                next_hour += timedelta(hours=1)
        boundaries = sorted(boundaries_set)
        result: list[PlanAction] = []
        previous: PlanAction | None = None
        for start, end in zip(boundaries, boundaries[1:]):
            selected = next((
                action for _, action in ordered
                if cls._naive_ts(action.start_time) <= start and cls._naive_ts(action.end_time) >= end
            ), None)
            if selected is None:
                previous = None
                continue
            selected_start = cls._naive_ts(selected.start_time)
            segment_end = selected.end_time if end == cls._naive_ts(selected.end_time) else (
                selected.start_time + (end - selected_start)
            )
            if (
                previous is selected and result and cls._naive_ts(result[-1].end_time) == start
                and (start.minute, start.second, start.microsecond) != (0, 0, 0)
            ):
                result[-1].end_time = segment_end
            else:
                result.append(PlanAction(
                    id=selected.id,
                    date_key=selected.date_key,
                    start_time=selected.start_time + (start - selected_start),
                    end_time=segment_end,
                    action=selected.action,
                    charge_power_w=selected.charge_power_w,
                    target_soc=selected.target_soc,
                    reason=selected.reason,
                    is_manual_override=selected.is_manual_override,
                ))
            previous = selected
        return result

    def _convert_active_charge_block_to_hold(self, day_key: str, now_local: datetime) -> int:
        """
        Convert the currently active charge period (hour or half hour) into hold.
        Later charge points are evaluated when they become active.
        """
        actions = PlanRepository.get_plan(day_key)
        if not actions:
            return 0

        active_index: int | None = None
        for idx, action in enumerate(actions):
            start = self._naive_ts(action.start_time)
            end = self._naive_ts(action.end_time)
            if start <= now_local < end:
                active_index = idx
                break

        if active_index is None:
            return 0
        if actions[active_index].action != "charge":
            return 0

        converted = 0
        active_action = actions[active_index]
        # The active period (full hour or half hour) always becomes hold, also when set manually.
        updated_active = PlanRepository.update_action(
            active_action.id,
            action="hold",
            charge_power_w=None,
            target_soc=None,
            reason="battery full: converted charge to hold",
        )
        if updated_active is not None:
            converted += 1
        return converted

    def _window_expected_consumption_kwh(self, start: datetime, end: datetime) -> float:
        if end <= start:
            return 0.0

        expected_daily, _ = self.planner.resolve_expected_daily_consumption(start.date())
        profile, _ = self.planner.resolve_hourly_consumption_profile(start.date())

        current = start
        total = 0.0
        while current < end:
            next_hour = (current + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
            segment_end = min(end, next_hour)
            segment_hours = max(0.0, (segment_end - current).total_seconds() / 3600.0)
            total += expected_daily * profile[current.hour] * segment_hours
            current = segment_end

        return max(0.0, total)

    def _horizon_days_from_now(self) -> list[date]:
        """
        Return calendar days that should be considered: today and tomorrow.
        Spot prices can only exist for today and tomorrow.
        """
        now = datetime.now(ZoneInfo(settings.timezone))
        today = now.date()
        return [today, today + timedelta(days=1)]

    def _should_fetch_day(self, target_day: date, now: datetime, existing_prices: list[PricePoint]) -> bool:
        """
        Price cadence:
        - Today's spot prices are relevant all day; keep refreshing.
        - Tomorrow's spot prices are published around 13:00 local time; never fetch before 13:00.
        - Days beyond tomorrow NEVER have spot prices published; never fetch.
        """
        today = now.date()
        tomorrow = today + timedelta(days=1)

        if target_day < today or target_day > tomorrow:
            return False

        if target_day == today:
            return True

        publish_hour = min(23, max(0, int(settings.day_ahead_publish_hour_local)))
        return now.hour >= publish_hour

    # ------------------------------------------------------------------
    # Core jobs
    # ------------------------------------------------------------------

    async def refresh_prices_and_replan(self, force: bool = False) -> int:
        """
        Fetch prices for forward horizon and re-plan only when new/changed
        price data arrives for a day.

        Once a plan is generated for a given set of prices, it remains locked
        until prices for that day change. With ``force`` every horizon day with
        stored prices is re-planned, even when prices are unchanged.
        """
        tz = ZoneInfo(settings.timezone)
        now = datetime.now(tz).replace(tzinfo=None)
        PriceRepository.clean_stale_dummy_prices(datetime.now(tz))
        days_to_fetch = self._horizon_days_from_now()
        planned_days: set[date] = set()

        for day in days_to_fetch:
            existing_prices = PriceRepository.get_by_day(day, settings.price_area)

            if not self._should_fetch_day(day, now, existing_prices):
                logger.info(
                    "Waiting for day-ahead prices for %s; skip fetch until %02d:00 local time",
                    day,
                    settings.day_ahead_publish_hour_local,
                )
                continue

            existing_price_map = {
                (
                    p.timestamp.replace(tzinfo=None) if p.timestamp.tzinfo else p.timestamp,
                    p.area,
                ): round(float(p.price_ore_per_kwh), 6)
                for p in existing_prices
            }

            try:
                fetched_prices = await self.price_provider.get_day_prices(day, settings.price_area)
            except Exception as exc:
                logger.warning("Price fetch failed for %s: %s", day, exc)
                continue

            if not fetched_prices:
                if day == (now.date() + timedelta(days=1)) and now.hour >= 14:
                    created_dummy = await self._ensure_dummy_future_prices_if_needed(day, now)
                    if created_dummy:
                        prices = PriceRepository.get_by_day(day, settings.price_area)
                        if prices:
                            soc = await self._resolve_start_soc_for_day(day)
                            await self._plan_and_simulate(day, prices, soc)
                            planned_days.add(day)
                        continue
                logger.warning(
                    "No price payload returned for %s; provider may not have published it yet for local publication hour %02d:00",
                    day,
                    settings.day_ahead_publish_hour_local,
                )
                continue

            fetched_price_map = {
                (
                    p.timestamp.replace(tzinfo=None) if p.timestamp.tzinfo else p.timestamp,
                    p.area,
                ): round(float(p.price_ore_per_kwh), 6)
                for p in fetched_prices
            }
            prices_changed = fetched_price_map != existing_price_map

            if not prices_changed:
                logger.debug("Prices unchanged for %s — plan remains locked", day)
                continue

            PriceRepository.upsert_prices(fetched_prices)
            prices = PriceRepository.get_by_day(day, settings.price_area)
            if not prices:
                continue

            day_key = day.isoformat()
            existing_plan = PlanRepository.get_plan(day_key)
            if existing_plan:
                logger.info("Prices changed for %s — regenerating locked plan for new price set", day)

            logger.info("Generating daily plan for %s", day)
            soc = await self._resolve_start_soc_for_day(day)
            await self._plan_and_simulate(day, prices, soc)
            planned_days.add(day)

        if force:
            for day in days_to_fetch:
                if day in planned_days:
                    continue
                prices = PriceRepository.get_by_day(day, settings.price_area)
                if not prices:
                    continue
                logger.info("Forced re-plan for %s from stored prices", day)
                soc = await self._resolve_start_soc_for_day(day)
                await self._plan_and_simulate(day, prices, soc)
                planned_days.add(day)
        await self._replan_stale_days(days_to_fetch, planned_days)
        return len(planned_days)

    async def manual_fetch_prices(self, replan_fetched: bool = False) -> int:
        """Fetch all currently relevant days; optionally re-plan the days that were fetched."""
        now = datetime.now(ZoneInfo(settings.timezone))
        fetched_days = 0
        replanned_days = 0
        for day in self._horizon_days_from_now():
            existing_prices = PriceRepository.get_by_day(day, settings.price_area)
            if not self._should_fetch_day(day, now, existing_prices):
                logger.info(
                    "Manual price fetch skipped for %s until %02d:00 local time",
                    day,
                    settings.day_ahead_publish_hour_local,
                )
                continue
            try:
                fetched = await self.price_provider.get_day_prices(day, settings.price_area)
            except Exception as exc:
                logger.warning("Manual price fetch failed for %s: %s", day, exc)
                continue
            if fetched:
                PriceRepository.upsert_prices(fetched)
                fetched_days += 1
                if replan_fetched:
                    prices = PriceRepository.get_by_day(day, settings.price_area)
                    if prices:
                        soc = await self._resolve_start_soc_for_day(day)
                        await self._plan_and_simulate(day, prices, soc)
                        replanned_days += 1
        logger.info("Manual price fetch completed for %s; fetched %d day(s)", now.date(), fetched_days)
        if replan_fetched:
            logger.info("Manual price fetch re-planned %d day(s)", replanned_days)
        return fetched_days

    async def manual_generate_plan(self) -> int:
        """Generate plans from prices already stored locally, without fetching."""
        planned_days = 0
        for day in self._horizon_days_from_now():
            prices = PriceRepository.get_by_day(day, settings.price_area)
            if not prices:
                continue
            soc = await self._resolve_start_soc_for_day(day)
            await self._plan_and_simulate(day, prices, soc)
            planned_days += 1
        logger.info("Manual plan generation completed for %d day(s)", planned_days)
        return planned_days

    async def midnight_replan_forward_horizon(self) -> None:
        """
        Force re-plan for the full forward horizon at local midnight.

        Unlike interval refresh, this updates days even when plans already exist,
        so the visible horizon stays fresh after date rollover.
        """
        now = datetime.now()
        today = now.date()
        replanned_days: list[str] = []

        for day in self._horizon_days_from_now():
            prices = PriceRepository.get_by_day(day, settings.price_area)

            if not self._should_fetch_day(day, now, prices):
                continue

            if not prices:
                try:
                    fetched = await self.price_provider.get_day_prices(day, settings.price_area)
                except Exception as exc:
                    logger.warning("Midnight replan failed to fetch prices for %s: %s", day, exc)
                    continue
                if fetched:
                    PriceRepository.upsert_prices(fetched)
                    prices = PriceRepository.get_by_day(day, settings.price_area)

            if not prices:
                continue

            soc = await self._resolve_start_soc_for_day(day)
            lock_hours = 0
            if day == today:
                lock_hours = max(0, int(settings.midnight_replan_lock_hours))
            await self._plan_and_simulate(day, prices, soc, lock_hours=lock_hours)
            replanned_days.append(day.isoformat())

        if replanned_days:
            logger.info(
                "Midnight forward replan completed for %d day(s): %s",
                len(replanned_days),
                ", ".join(replanned_days),
            )
        else:
            logger.info("Midnight forward replan completed with no replanned days")

    async def daily_quality_gate_replan(self) -> None:
        """
        Deterministic daily quality gate after day-ahead publication:
        - Focuses on tomorrow's plan
        - Re-fetches prices and regenerates plan when available
        """
        if not settings.planning_quality_gate_enabled:
            return

        now = datetime.now()
        target_day = now.date() + timedelta(days=1)

        existing_prices = PriceRepository.get_by_day(target_day, settings.price_area)
        if not self._should_fetch_day(target_day, now, existing_prices):
            logger.info(
                "Quality gate skipped for %s before publication window (%02d:00)",
                target_day,
                settings.day_ahead_publish_hour_local,
            )
            return

        try:
            fetched_prices = await self.price_provider.get_day_prices(target_day, settings.price_area)
        except Exception as exc:
            logger.warning("Quality gate price fetch failed for %s: %s", target_day, exc)
            return

        if fetched_prices:
            PriceRepository.upsert_prices(fetched_prices)

        prices = PriceRepository.get_by_day(target_day, settings.price_area)
        if not prices:
            logger.warning("Quality gate could not build plan for %s: no prices", target_day)
            return

        soc = await self._resolve_start_soc_for_day(target_day)
        await self._plan_and_simulate(target_day, prices, soc)
        logger.info("Daily quality gate completed for %s", target_day)

    async def afternoon_dummy_plan_if_needed(self) -> None:
        """Create zero-price fallback for tomorrow once 14:00 has passed and real prices are still missing."""
        if not settings.allow_dummy_prices:
            return

        tz = ZoneInfo(settings.timezone)
        now = datetime.now(tz)
        target_day = now.date() + timedelta(days=1)

        prices = PriceRepository.get_by_day(target_day, settings.price_area)
        has_real_prices = any(not p.source.lower().startswith("dummy") for p in prices) and self._has_full_hourly_price_shape(prices)
        if has_real_prices:
            return

        try:
            fetched = await self.price_provider.get_day_prices(target_day, settings.price_area)
        except Exception as exc:
            logger.warning("Afternoon price check failed for %s: %s", target_day, exc)
            fetched = []

        if fetched:
            PriceRepository.upsert_prices(fetched)
            prices = PriceRepository.get_by_day(target_day, settings.price_area)
            if self._has_full_hourly_price_shape(prices):
                soc = await self._resolve_start_soc_for_day(target_day)
                await self._plan_and_simulate(target_day, prices, soc)
                return

        dummy_prices = self._build_dummy_prices_for_day(target_day, source="dummy-afternoon-fallback")
        PriceRepository.upsert_prices(dummy_prices)
        soc = await self._resolve_start_soc_for_day(target_day)
        await self._plan_and_simulate(target_day, dummy_prices, soc)
        logger.warning(
            "Created dummy zero-price fallback for %s at local 14:00 because day-ahead prices are still unavailable; real prices will replace them automatically",
            target_day,
        )

    async def midnight_dummy_plan_if_needed(self) -> None:
        """Create zero-price data and a usable plan only when tomorrow is still empty at 23:59."""
        if not settings.allow_dummy_prices:
            return

        tz = ZoneInfo(settings.timezone)
        now = datetime.now(tz)
        target_day = now.date() + timedelta(days=1)
        prices = PriceRepository.get_by_day(target_day, settings.price_area)

        if self._has_full_hourly_price_shape(prices):
            logger.info("Midnight dummy fallback skipped for %s: prices already available", target_day)
            return

        try:
            fetched = await self.price_provider.get_day_prices(target_day, settings.price_area)
        except Exception as exc:
            logger.warning("Midnight final price fetch failed for %s: %s", target_day, exc)
            fetched = []

        if fetched:
            PriceRepository.upsert_prices(fetched)
            prices = PriceRepository.get_by_day(target_day, settings.price_area)

        if self._has_full_hourly_price_shape(prices):
            logger.info("Midnight dummy fallback skipped for %s: prices arrived on final retry", target_day)
            soc = await self._resolve_start_soc_for_day(target_day)
            await self._plan_and_simulate(target_day, prices, soc)
            return

        prices = self._build_dummy_prices_for_day(target_day, source="dummy-midnight-fallback")
        PriceRepository.upsert_prices(prices)
        soc = await self._resolve_start_soc_for_day(target_day)
        await self._plan_and_simulate(target_day, prices, soc)
        logger.warning(
            "Created dummy zero-price fallback for %s after final 23:59 price check; manual planning remains available",
            target_day,
        )

    async def snapshot_power(self) -> None:
        data = await self.inverter_client.get_realtime()
        counters = await self.inverter_client.get_meter_counters_wh()
        snapshot = PowerSnapshot(
            timestamp=data.timestamp,
            grid_power_w=data.grid_power_w,
            load_power_w=data.load_power_w,
            pv_power_w=data.pv_power_w,
            battery_power_w=data.battery_power_w,
            battery_soc=data.battery_soc,
            meter_import_wh=counters[0] if counters else None,
            meter_export_wh=counters[1] if counters else None,
            car_wh=charger.energy_counter_wh(),
        )
        PowerRepository.add_snapshot(snapshot)

    async def adaptive_solar_replan(self) -> None:
        """
        Re-plan during the day when PV output suddenly ramps up.
        Trigger: PV above threshold and either exporting to grid or at least
        supplying most of current household load.
        """
        if not settings.solar_replan_enabled:
            return

        try:
            realtime = await self.inverter_client.get_realtime()
        except Exception as exc:
            logger.debug("Adaptive solar replan skipped (inverter unavailable): %s", exc)
            return

        pv_w = float(realtime.pv_power_w)
        grid_w = float(realtime.grid_power_w)
        load_w = float(realtime.load_power_w)

        pv_trigger = pv_w >= settings.solar_replan_trigger_w
        surplus_trigger = grid_w < -300 or pv_w >= max(0.0, load_w * 0.9)
        if not (pv_trigger and surplus_trigger):
            return

        now = datetime.now()
        cooldown = timedelta(minutes=max(1, settings.solar_replan_cooldown_minutes))
        if self._last_solar_replan_at and now - self._last_solar_replan_at < cooldown:
            return

        for day in self._horizon_days_from_now():
            prices = PriceRepository.get_by_day(day, settings.price_area)
            if not self._should_fetch_day(day, now, prices):
                continue
            if not prices:
                try:
                    fetched = await self.price_provider.get_day_prices(day, settings.price_area)
                except Exception as exc:
                    logger.warning("Adaptive solar replan failed to fetch prices for %s: %s", day, exc)
                    continue
                if fetched:
                    PriceRepository.upsert_prices(fetched)
                    prices = PriceRepository.get_by_day(day, settings.price_area)
            if not prices:
                continue

            soc_for_day = await self._resolve_start_soc_for_day(day)
            await self._plan_and_simulate(day, prices, soc_for_day)

        self._last_solar_replan_at = now
        logger.info(
            "Adaptive solar replan executed (pv=%.0fW, grid=%.0fW, load=%.0fW)",
            pv_w,
            grid_w,
            load_w,
        )

    async def intraday_guarded_replan(self) -> None:
        """
        Intraday re-plan with guardrails:
        - runs on interval
        - triggers only when recent consumption deviates enough from expectation
        - keeps the next N hours frozen to avoid churn
        """
        if not settings.intraday_replan_enabled:
            return

        now = datetime.now(ZoneInfo(settings.timezone)).replace(tzinfo=None)
        lock_hours = max(0, int(settings.intraday_replan_lock_hours))
        live_soc = await self._fetch_soc()
        low_soc_threshold = float(settings.battery_min_soc) + float(settings.low_soc_force_charge_margin_percent)
        force_low_soc_replan = bool(settings.low_soc_force_charge_enabled) and (live_soc <= low_soc_threshold)

        if force_low_soc_replan:
            day = now.date()
            prices = PriceRepository.get_by_day(day, settings.price_area)
            if not prices:
                try:
                    fetched = await self.price_provider.get_day_prices(day, settings.price_area)
                    if fetched:
                        PriceRepository.upsert_prices(fetched)
                        prices = PriceRepository.get_by_day(day, settings.price_area)
                except Exception as exc:
                    logger.warning("Low-SOC replan price fetch failed for %s: %s", day, exc)
                    return
            if not prices:
                return

            await self._plan_and_simulate(day, prices, live_soc, lock_hours=lock_hours)
            self._last_intraday_replan_at = datetime.now()
            logger.warning(
                "Low-SOC guarded replan executed (soc=%.1f%% threshold=%.1f%%)",
                live_soc,
                low_soc_threshold,
            )
            return

        lookback_hours = max(1, lock_hours)
        start = now - timedelta(hours=lookback_hours)

        actual_kwh, samples = PowerRepository.estimate_consumption_kwh_in_window(start=start, end=now)
        if samples == 0:
            return

        expected_kwh = self._window_expected_consumption_kwh(start=start, end=now)
        if expected_kwh <= 0.1:
            return

        deviation = abs(actual_kwh - expected_kwh) / expected_kwh
        threshold = max(0.05, float(settings.intraday_replan_consumption_deviation_trigger_ratio))
        if deviation < threshold:
            return

        day = now.date()
        prices = PriceRepository.get_by_day(day, settings.price_area)
        if not prices:
            try:
                fetched = await self.price_provider.get_day_prices(day, settings.price_area)
                if fetched:
                    PriceRepository.upsert_prices(fetched)
                    prices = PriceRepository.get_by_day(day, settings.price_area)
            except Exception as exc:
                logger.warning("Intraday replan price fetch failed for %s: %s", day, exc)
                return
        if not prices:
            return

        await self._plan_and_simulate(day, prices, live_soc, lock_hours=lock_hours)
        self._last_intraday_replan_at = datetime.now()
        logger.info(
            "Intraday guarded replan executed (actual=%.2f kWh expected=%.2f kWh deviation=%.1f%%)",
            actual_kwh,
            expected_kwh,
            deviation * 100.0,
        )

    async def update_planner_kpis_and_autotune(self) -> None:
        if not settings.kpi_tracking_enabled:
            return

        tz = ZoneInfo(settings.timezone)
        target_day = (datetime.now(tz) - timedelta(days=1)).date()
        day_key = target_day.isoformat()

        simulation = SimulationRepository.get_points(day_key)
        planned_grid_kwh = sum(max(0.0, float(point.projected_grid_kwh)) for point in simulation)

        reserve_start = max(0, min(23, int(settings.reserve_soc_start_hour_local)))
        reserve_end = max(1, min(24, int(settings.reserve_soc_end_hour_local)))

        def _in_peak(hour: int) -> bool:
            if reserve_start < reserve_end:
                return reserve_start <= hour < reserve_end
            return hour >= reserve_start or hour < reserve_end

        planned_peak_import_kwh = sum(
            max(0.0, float(point.projected_grid_kwh))
            for point in simulation
            if _in_peak(point.timestamp.astimezone(tz).hour if point.timestamp.tzinfo else point.timestamp.hour)
        )

        day_start = datetime.combine(target_day, datetime.min.time())
        day_end = day_start + timedelta(days=1)
        with_peak_start = day_start + timedelta(hours=reserve_start)
        with_peak_end = day_start + timedelta(hours=reserve_end if reserve_end > reserve_start else reserve_end + 24)

        actual_grid_kwh = 0.0
        actual_peak_import_kwh = 0.0
        with SessionLocal() as session:
            snapshots = list(
                session.execute(
                    select(PowerSnapshot)
                    .where(
                        PowerSnapshot.timestamp >= day_start,
                        PowerSnapshot.timestamp < day_end,
                    )
                    .order_by(PowerSnapshot.timestamp.asc())
                ).scalars()
            )

        for idx, current in enumerate(snapshots):
            if idx + 1 < len(snapshots):
                next_ts = snapshots[idx + 1].timestamp
                delta_hours = max(0.0, (next_ts - current.timestamp).total_seconds() / 3600.0)
            else:
                delta_hours = 5.0 / 60.0
            delta_hours = min(delta_hours, 0.25)

            import_kwh = max(0.0, float(current.grid_power_w) / 1000.0) * delta_hours
            actual_grid_kwh += import_kwh

            ts = current.timestamp.replace(tzinfo=None) if current.timestamp.tzinfo else current.timestamp
            peak_match = False
            if reserve_start < reserve_end:
                peak_match = reserve_start <= ts.hour < reserve_end
            else:
                peak_match = ts.hour >= reserve_start or ts.hour < reserve_end
            if peak_match:
                actual_peak_import_kwh += import_kwh

        expected_daily_consumption_kwh, _ = self.planner.resolve_expected_daily_consumption(target_day)
        realized_daily_consumption_kwh, _ = PowerRepository.estimate_daily_consumption_kwh(target_day)
        baseline = max(1.0, actual_grid_kwh)
        plan_error_ratio = abs(actual_grid_kwh - planned_grid_kwh) / baseline

        soc_at_peak_start = 0.0
        peak_candidates = [s for s in snapshots if (s.timestamp.hour == reserve_start)]
        if peak_candidates:
            soc_at_peak_start = float(peak_candidates[0].battery_soc)
        elif snapshots:
            soc_at_peak_start = float(snapshots[-1].battery_soc)

        KPIRepository.upsert_daily_kpi(
            PlannerKPI(
                date_key=day_key,
                planned_grid_kwh=round(planned_grid_kwh, 3),
                actual_grid_kwh=round(actual_grid_kwh, 3),
                planned_peak_import_kwh=round(planned_peak_import_kwh, 3),
                actual_peak_import_kwh=round(actual_peak_import_kwh, 3),
                plan_error_ratio=round(plan_error_ratio, 4),
                soc_at_peak_start=round(soc_at_peak_start, 2),
                expected_daily_consumption_kwh=round(expected_daily_consumption_kwh, 3),
                realized_daily_consumption_kwh=round(realized_daily_consumption_kwh, 3),
                updated_at=datetime.now(tz),
            )
        )

        if not settings.auto_tuning_enabled:
            return

        recent = KPIRepository.get_recent(limit=5)
        if not recent:
            return

        ratios = [k.realized_daily_consumption_kwh / max(1.0, k.expected_daily_consumption_kwh) for k in recent]
        target_ratio = sum(ratios) / len(ratios)
        step_limit = max(0.01, float(settings.auto_tuning_step_max_ratio))
        bounded_ratio = max(1.0 - step_limit, min(1.0 + step_limit, target_ratio))
        settings.expected_daily_consumption_kwh = max(
            5.0,
            float(settings.expected_daily_consumption_kwh) * bounded_ratio,
        )
        logger.info(
            "Auto-tuned expected_daily_consumption_kwh to %.2f (ratio %.3f)",
            settings.expected_daily_consumption_kwh,
            bounded_ratio,
        )

    async def _action_while_car_charges(self, action: str) -> str:
        """The plan's action, changed while the car charges to what was chosen for the battery with the charging."""
        limit = charger.controller.battery_limit_now() if charger.is_configured() else None
        if limit is None:
            self._car_limit_reached = False
            return action
        # A battery that is being filled goes on with it
        if action not in ("auto", "hold"):
            return action
        if limit >= 100:
            return "hold"
        try:
            soc = float((await self.inverter_client.get_realtime()).battery_soc)
        except Exception:
            return action
        # Some room above the limit, so the battery does not go on and off around it
        self._car_limit_reached = soc <= limit + (2 if self._car_limit_reached else 0)
        return "hold" if self._car_limit_reached else "auto"

    async def execute_current_plan_action(self) -> None:
        """
        Execution layer: applies the currently active plan action to inverter.
        """
        if not self._execution_enabled:
            return

        now_local = datetime.now(ZoneInfo(settings.timezone)).replace(tzinfo=None)
        day_key = now_local.date().isoformat()
        actions = PlanRepository.get_plan(day_key)

        current_action = "hold"
        current_is_manual_override = False
        current_charge_power_w: float | None = None
        current_start = now_local.replace(minute=0, second=0, microsecond=0)
        current_end = current_start + timedelta(hours=1)
        for action in actions:
            start = action.start_time.replace(tzinfo=None) if action.start_time.tzinfo else action.start_time
            end = action.end_time.replace(tzinfo=None) if action.end_time.tzinfo else action.end_time
            if start <= now_local < end:
                current_action = action.action
                current_is_manual_override = bool(action.is_manual_override)
                current_charge_power_w = action.charge_power_w
                current_start = start
                current_end = end
                break

        runtime_action = current_action
        realtime_for_hold: object | None = None

        # If the battery is full, only the active charge period becomes hold.
        if runtime_action == "charge":
            try:
                realtime_charge = await self.inverter_client.get_realtime()
                soc = float(realtime_charge.battery_soc)
                battery_power_w = float(realtime_charge.battery_power_w)
                max_soc = float(settings.battery_max_soc)
                at_max_soc = soc >= (max_soc - 0.2)
                near_full_and_not_charging = (soc >= (max_soc - 1.0)) and (battery_power_w > -50.0)
                if at_max_soc or near_full_and_not_charging:
                    converted = self._convert_active_charge_block_to_hold(day_key, now_local)
                    runtime_action = "hold"
                    current_charge_power_w = None
                    if converted > 0:
                        logger.info(
                            "Battery saturated/near-full (soc=%.1f%%, battery_power=%.1fW): converted %d charge action(s) to hold",
                            soc,
                            battery_power_w,
                            converted,
                        )
            except Exception:
                pass

        # Backward compatibility: old non-manual plans may still contain "discharge".
        # New planner uses "auto" instead.
        if runtime_action == "discharge" and not current_is_manual_override:
            runtime_action = "auto"

        # If plan says hold but there is clear PV surplus export and battery is not full,
        # force charge to capture excess solar instead of curtailing/exporting.
        if runtime_action == "hold" and settings.hold_solar_capture_enabled:
            try:
                realtime_for_hold = await self.inverter_client.get_realtime()
                pv_w = max(0.0, float(realtime_for_hold.pv_power_w))
                load_w = max(0.0, float(realtime_for_hold.load_power_w))
                grid_w = float(realtime_for_hold.grid_power_w)
                soc = float(realtime_for_hold.battery_soc)
                surplus_w = pv_w - load_w
                if (
                    pv_w >= float(settings.hold_solar_capture_pv_w_threshold)
                    and grid_w <= float(settings.hold_solar_capture_export_w_threshold)
                    and surplus_w >= float(settings.hold_override_min_surplus_w)
                    and soc < (float(settings.battery_max_soc) - 0.2)
                ):
                    runtime_action = "charge"
                    current_charge_power_w = round(float(settings.max_charge_kw) * 1000.0, 1)
                    logger.info(
                        "Hold overridden to charge due to solar surplus (pv=%.1fW, load=%.1fW, surplus=%.1fW, grid=%.1fW, soc=%.1f%%)",
                        pv_w,
                        load_w,
                        surplus_w,
                        grid_w,
                        soc,
                    )
            except Exception:
                pass

        # Emergency guard: when SOC is too close to minimum, do not keep holding.
        if runtime_action == "hold" and settings.low_soc_force_charge_enabled:
            try:
                realtime_low_soc = realtime_for_hold or await self.inverter_client.get_realtime()
                low_soc_threshold = float(settings.battery_min_soc) + float(settings.low_soc_force_charge_margin_percent)
                if float(realtime_low_soc.battery_soc) <= low_soc_threshold:
                    runtime_action = "charge"
                    current_charge_power_w = round(float(settings.max_charge_kw) * 1000.0, 1)
                    logger.warning(
                        "Hold overridden to charge due to low SOC (soc=%.1f%% threshold=%.1f%%)",
                        float(realtime_low_soc.battery_soc),
                        low_soc_threshold,
                    )
            except Exception:
                pass

        if not current_is_manual_override:
            chosen_action = await self._action_while_car_charges(runtime_action)
            if chosen_action != runtime_action:
                logger.debug("The car charges: %s instead of %s", chosen_action, runtime_action)
                runtime_action, current_charge_power_w = chosen_action, None

        power_signature = "" if current_charge_power_w is None else f"{current_charge_power_w:.1f}"
        signature = (runtime_action, current_start.isoformat(), f"{current_end.isoformat()}|{power_signature}")
        if runtime_action != "charge" and signature == self._last_executed_signature:
            if runtime_action == "hold":
                try:
                    realtime = realtime_for_hold or await self.inverter_client.get_realtime()
                    battery_power_w = float(realtime.battery_power_w)
                    if battery_power_w > float(settings.hold_discharge_reassert_threshold_w):
                        logger.info(
                            "Hold discharge drift detected (battery_power_w=%.1fW), forcing immediate re-apply",
                            battery_power_w,
                        )
                    elif abs(battery_power_w) > float(settings.hold_reassert_threshold_w):
                        logger.info(
                            "Hold drift detected (battery_power_w=%.1fW), forcing immediate re-apply",
                            battery_power_w,
                        )
                    else:
                        refresh_sec = max(60, int(settings.execution_non_charge_refresh_seconds))
                        if self._last_executed_at and (datetime.now() - self._last_executed_at).total_seconds() < refresh_sec:
                            return
                except Exception:
                    refresh_sec = max(60, int(settings.execution_non_charge_refresh_seconds))
                    if self._last_executed_at and (datetime.now() - self._last_executed_at).total_seconds() < refresh_sec:
                        return
            else:
                refresh_sec = max(60, int(settings.execution_non_charge_refresh_seconds))
                if self._last_executed_at and (datetime.now() - self._last_executed_at).total_seconds() < refresh_sec:
                    return

        ok = await self.inverter_client.apply_action(runtime_action, charge_power_w=current_charge_power_w)
        if ok:
            self._last_executed_signature = signature
            self._last_executed_at = datetime.now()

    async def force_reconcile_current_action(self) -> None:
        """
        Force immediate execution re-check after API mutations (plan overrides/updates).
        """
        self._last_executed_signature = None
        await self.execute_current_plan_action()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        interval_min = max(1, settings.price_recheck_interval_minutes)
        publish_hour = min(23, max(0, int(settings.day_ahead_publish_hour_local)))
        quality_minute = max(0, min(59, int(settings.planning_quality_gate_minute_local)))
        retry_minute = max(0, min(59, int(settings.planning_quality_gate_retry_minute_local)))

        # Runs every N minutes: fetch prices for forward horizon, re-plan on changes
        self.scheduler.add_job(
            self.refresh_prices_and_replan,
            "interval",
            minutes=interval_min,
            id="price-refresh-replan",
        )

        # Deterministic day-ahead safety net around publication window.
        self.scheduler.add_job(
            self.refresh_prices_and_replan,
            "cron",
            hour=publish_hour,
            minute=quality_minute,
            id="day-ahead-refresh-primary",
        )
        self.scheduler.add_job(
            self.refresh_prices_and_replan,
            "cron",
            hour=publish_hour,
            minute=retry_minute,
            id="day-ahead-refresh-retry",
        )

        # Daily quality gate focused on tomorrow's final day-ahead plan quality.
        self.scheduler.add_job(
            self.daily_quality_gate_replan,
            "cron",
            hour=publish_hour,
            minute=quality_minute,
            id="daily-quality-gate-primary",
        )
        self.scheduler.add_job(
            self.daily_quality_gate_replan,
            "cron",
            hour=publish_hour,
            minute=retry_minute,
            id="daily-quality-gate-retry",
        )

        # Last-resort manual-planning fallback if tomorrow is still unpublished.
        # Deterministic afternoon fallback at 14:00 when future day-ahead prices are still missing.
        self.scheduler.add_job(
            self.afternoon_dummy_plan_if_needed,
            "cron",
            hour=14,
            minute=0,
            id="afternoon-dummy-plan-fallback",
        )

        self.scheduler.add_job(
            self.midnight_dummy_plan_if_needed,
            "cron",
            hour=23,
            minute=59,
            id="midnight-dummy-plan-fallback",
        )

        # Power snapshot every 5 minutes
        self.scheduler.add_job(self.snapshot_power, "interval", minutes=5, id="power-snapshot")

        # Statistics: every hour gets the price that applied then, also when nobody opens the page.
        self.scheduler.add_job(stats.refresh, "interval", minutes=60, id="stats-refresh")

        # KPI and auto-tuning once per day.
        self.scheduler.add_job(
            self.update_planner_kpis_and_autotune,
            "cron",
            hour=0,
            minute=25,
            id="planner-kpi-autotune",
        )

        # Apply active plan action to inverter.
        self.scheduler.add_job(
            self.execute_current_plan_action,
            "interval",
            seconds=max(10, settings.execution_interval_seconds),
            id="plan-execution",
        )

        # Intraday auto-replan is intentionally disabled.

        self.scheduler.start()

        # Run an immediate price fetch + plan on startup (don't block start())
        import asyncio
        loop = asyncio.get_event_loop()
        loop.create_task(self.refresh_prices_and_replan())
        loop.create_task(self.update_planner_kpis_and_autotune())
        loop.create_task(self.execute_current_plan_action())

    def shutdown(self) -> None:
        self.scheduler.shutdown(wait=False)
