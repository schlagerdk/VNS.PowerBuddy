"""
TariffService — fetches the Danish DSO network tariff (Nettarif C, DT_C_01)
from Energi Data Service and combines it with fixed state fees so the planner
can optimise on total cost (spot + network + state taxes).

Tariff layers (all in øre/kWh, excluding VAT):
  1. Network tariff      — time-varying, fetched fresh from DatahubPricelist
  2. Energinet systemtarif — flat, configured via POWERBUDDY_TARIFF_ENERGINET_ORE
  3. Elafgift (state tax) — flat, configured via POWERBUDDY_TARIFF_ELAFGIFT_ORE; with electric
     heating, what is bought over the year's threshold pays the reduced rate

VAT (25 %) is applied on top for display purposes only; the optimizer works with
pre-VAT values because VAT is proportional and does not change hour ranking.
"""
from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import date, datetime
import time
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

from powerbuddy.config import settings

logger = logging.getLogger(__name__)

# ── Fallback Nettarif C values ────────────────────────────────────────────────
# Captured from DatahubPricelist for Radius Elnet A/S / DT_C_01 on 2026-Q1.
# Used when the live API call fails.
_FALLBACK_NETWORK_ORE: list[float] = [
    10.617, 10.617, 10.617, 10.617, 10.617, 10.617,   # h00-05  (lav)
    15.926, 15.926, 15.926, 15.926, 15.926, 15.926,   # h06-11  (dag)
    15.926, 15.926, 15.926, 15.926, 15.926,            # h12-16  (dag)
    41.408, 41.408, 41.408, 41.408,                    # h17-20  (peak)
    15.926, 15.926, 15.926,                            # h21-23  (dag)
]

# The price list allows few requests: after a failed one, wait before asking again
_PERIODS_RETRY_SECONDS = 60.0

_DATAHUB_URL = "https://api.energidataservice.dk/dataset/DatahubPricelist"


def export_price_ore(spot_ore: float) -> float:
    """What a sold kWh is paid: the spot price less the supplier's fee when that is set, else the fixed price."""
    if settings.feed_in_spot_fee_ore is None:
        return float(settings.feed_in_tariff_ore)
    return spot_ore - float(settings.feed_in_spot_fee_ore)


@dataclass(slots=True)
class NetworkTariffPeriod:
    """The hourly network tariff (øre/kWh, excl. VAT) from one day until another (not included)."""

    valid_from: date
    valid_to: date
    hourly_ore: list[float]

    def covers(self, day: date) -> bool:
        return self.valid_from <= day < self.valid_to


class TariffService:
    """
    Provides a 24-element hourly tariff profile (øre/kWh, excl. VAT) for use
    in the battery day planner.  Data is refreshed at most once per calendar day.
    """

    def __init__(self) -> None:
        self._cached_network: list[float] | None = None
        self._cache_date: date | None = None
        self._cached_periods: list[NetworkTariffPeriod] | None = None
        self._periods_date: date | None = None
        self._periods_retry_at = 0.0
        self._periods_lock = asyncio.Lock()
        self._manual_network_override: list[float] | None = None
        # What was bought so far this calendar year (year, kWh), from the statistics
        self._year_import: tuple[int, float] = (0, 0.0)
        self._state_path = Path("./data/tariff_overrides.json")
        self._load_persisted_overrides()

    # ── Public interface ──────────────────────────────────────────────────────

    async def get_network_tariff_24h(self) -> list[float]:
        """
        Returns 24 hourly Nettarif C values in øre/kWh (excl. VAT).
        Refreshes from the API once per day; falls back to hardcoded values on error.
        """
        today = date.today()
        if self._manual_network_override is not None:
            return list(self._manual_network_override)
        if self._cached_network is not None and self._cache_date == today:
            return self._cached_network

        # The same answer serves the plan and the statistics: the price list allows few requests
        periods = await self.get_network_tariff_periods() or []
        current = next((period.hourly_ore for period in periods if period.covers(today)), None)
        if current is not None:
            self._cached_network = current
            # The last known ones are used until today's can be fetched
            self._cache_date = self._periods_date
            logger.info(
                "Network tariff refreshed from DatahubPricelist: h17-20 peak = %.3f øre/kWh",
                current[17],
            )
            return current

        # Return fallback (but don't cache it against today so next run retries)
        return list(_FALLBACK_NETWORK_ORE)

    async def get_network_tariff_periods(self) -> list[NetworkTariffPeriod] | None:
        """
        The network tariffs there have been, newest first, for pricing hours that are over.
        The last ones known when they cannot be fetched. None when there are none: a past
        hour is then priced later, not by a guess.
        """
        # One request at a time: those who wait get its answer
        async with self._periods_lock:
            return await self._network_tariff_periods()

    async def _network_tariff_periods(self) -> list[NetworkTariffPeriod] | None:
        if self._manual_network_override is not None:
            return [NetworkTariffPeriod(date.min, date.max, list(self._manual_network_override))]
        today = date.today()
        if self._cached_periods is not None and self._periods_date == today:
            return self._cached_periods
        if time.monotonic() < self._periods_retry_at:
            return self._cached_periods
        params = {
            "limit": 100,
            "filter": json.dumps(
                {"ChargeOwner": settings.tariff_network_owner, "ChargeTypeCode": settings.tariff_network_code}
            ),
            "sort": "ValidFrom DESC",
        }
        try:
            async with httpx.AsyncClient(timeout=20) as client:
                resp = await client.get(_DATAHUB_URL, params=params)
                resp.raise_for_status()
                records = resp.json().get("records", [])
            periods = [
                NetworkTariffPeriod(
                    date.fromisoformat(rec["ValidFrom"][:10]),
                    date.fromisoformat(rec["ValidTo"][:10]) if rec.get("ValidTo") else date.max,
                    self._hourly_ore(rec),
                )
                for rec in records
            ]
        except Exception as exc:
            logger.warning("DatahubPricelist fetch failed (%s)", exc)
            periods = []
        if not periods:
            self._periods_retry_at = time.monotonic() + _PERIODS_RETRY_SECONDS
            return self._cached_periods
        self._cached_periods, self._periods_date = periods, today
        return periods

    def update_runtime_config(
        self,
        network_owner: str | None = None,
        network_code: str | None = None,
        energinet_ore_flat: float | None = None,
        elafgift_ore_flat: float | None = None,
        vat_factor: float | None = None,
    ) -> None:
        if network_owner is not None:
            settings.tariff_network_owner = network_owner
        if network_code is not None:
            settings.tariff_network_code = network_code
        if energinet_ore_flat is not None:
            settings.tariff_energinet_ore = float(energinet_ore_flat)
        if elafgift_ore_flat is not None:
            settings.tariff_elafgift_ore = float(elafgift_ore_flat)
        if vat_factor is not None:
            settings.tariff_vat_factor = float(vat_factor)

        # Invalidate cache so next read pulls new data if owner/code changed.
        self._cached_network = None
        self._cache_date = None
        self._cached_periods = None
        self._periods_retry_at = 0.0
        self._save_persisted_overrides()

    def set_manual_network_override(self, hourly_ore: list[float]) -> None:
        if len(hourly_ore) != 24:
            raise ValueError("network override must contain 24 hourly values")
        self._manual_network_override = [float(v) for v in hourly_ore]
        self._save_persisted_overrides()

    def clear_manual_network_override(self) -> None:
        self._manual_network_override = None
        self._save_persisted_overrides()

    def set_year_import_kwh(self, year: int, kwh: float) -> None:
        self._year_import = (int(year), float(kwh))

    def year_import_kwh(self) -> float:
        """What was bought so far this calendar year, as the statistics last counted it."""
        year, kwh = self._year_import
        return kwh if year == datetime.now(ZoneInfo(settings.timezone)).year else 0.0

    def elafgift_ore(self, bought_before_kwh: float | None = None, kwh: float = 0.0) -> float:
        """
        The elafgift per kWh (øre, excl. VAT) for kWh bought when bought_before_kwh were bought
        earlier in the year (default: so far this year). With electric heating what is over the
        threshold pays the reduced rate; kWh that cross it pay the two rates in proportion.
        """
        full = float(settings.tariff_elafgift_ore)
        if not settings.tariff_electric_heating:
            return full
        reduced = min(full, float(settings.tariff_electric_heating_elafgift_ore))
        before = self.year_import_kwh() if bought_before_kwh is None else max(0.0, bought_before_kwh)
        under = max(0.0, float(settings.tariff_electric_heating_threshold_kwh) - before)
        if kwh <= 0.0:
            return full if under > 0.0 else reduced
        full_kwh = min(kwh, under)
        return (full_kwh * full + (kwh - full_kwh) * reduced) / kwh

    def total_tariff_ore_24h(self, network_tariff: list[float], elafgift_ore: float | None = None) -> list[float]:
        """
        Everything paid per imported kWh on top of spot, excl. VAT: hourly network
        tariff + Energinet + elafgift + supplier markup. The elafgift is the one paid now
        unless another is given.

        This is the single price model: the planner optimises (spot + this) * VAT and
        the dashboard shows the same number.
        """
        flat = (
            settings.tariff_energinet_ore
            + (self.elafgift_ore() if elafgift_ore is None else elafgift_ore)
            + max(0.0, float(settings.price_supplier_markup_ore))
        )
        return [n + flat for n in network_tariff]

    # ── Private helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _hourly_ore(rec: dict) -> list[float]:
        # Price fields are 1-indexed (Price1 = h00, Price24 = h23) in DKK/kWh.
        return [(rec.get(f"Price{i + 1}") or 0.0) * 100.0 for i in range(24)]

    def _load_persisted_overrides(self) -> None:
        if not self._state_path.exists():
            return
        try:
            payload = json.loads(self._state_path.read_text(encoding="utf-8"))
        except Exception as exc:
            logger.warning("Failed reading tariff override file: %s", exc)
            return

        runtime = payload.get("runtime", {})
        self.update_runtime_config(
            network_owner=runtime.get("network_owner"),
            network_code=runtime.get("network_code"),
            energinet_ore_flat=runtime.get("energinet_ore_flat"),
            elafgift_ore_flat=runtime.get("elafgift_ore_flat"),
            vat_factor=runtime.get("vat_factor"),
        )

        manual = payload.get("manual_network_tariff_ore_per_hour")
        if isinstance(manual, list) and len(manual) == 24:
            self._manual_network_override = [float(v) for v in manual]

    def _save_persisted_overrides(self) -> None:
        self._state_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "runtime": {
                "network_owner": settings.tariff_network_owner,
                "network_code": settings.tariff_network_code,
                "energinet_ore_flat": settings.tariff_energinet_ore,
                "elafgift_ore_flat": settings.tariff_elafgift_ore,
                "vat_factor": settings.tariff_vat_factor,
            },
            "manual_network_tariff_ore_per_hour": self._manual_network_override,
        }
        self._state_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


# Module-level singleton — import this everywhere.
tariff_service = TariffService()
