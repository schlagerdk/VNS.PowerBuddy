"""Whether the home battery should help to charge the car, and how far down it may be used."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any, Sequence

# The limit that keeps the whole battery out of the charging
SAVE_ALL = 100
_STEP = 5
# Filling the battery again must be this much cheaper than the grid is now, or it is not worth it
_WORTH_IT = 0.9


@dataclass(slots=True)
class HourOutlook:
	epoch: float
	# kr per kWh, or None while it is not known
	price: float | None
	# What the house is expected to use, less what the sun gives; negative when the sun gives more
	net_kwh: float
	# True when the plan fills the battery from the grid in this hour
	refills: bool = False


@dataclass(slots=True)
class BatteryOutlook:
	soc: float | None
	capacity_kwh: float
	min_soc: float
	charge_efficiency: float = 0.93
	discharge_efficiency: float = 0.93
	# kr per kWh in or out of the battery
	wear: float = 0.0


def advise(hours: Sequence[HourOutlook], charging: set[float], battery: BatteryOutlook) -> dict[str, Any]:
	"""
	The advice for a charging in these hours.

	The battery is worth most where the grid is dearest. What the house needs of it in the hours that are dearer than
	the charging, before the plan fills it again, is kept; the rest may go to the car, if it is cheaper to fill the
	battery again than to charge the car from the grid.
	"""
	lowest = int(math.ceil((battery.min_soc + _STEP) / _STEP) * _STEP)
	known = [hour for hour in hours if hour.epoch in charging and hour.price is not None]
	if not known or battery.soc is None or battery.capacity_kwh <= 0:
		return {"use": False, "limit": max(lowest, 50), "reason": "unknown"}

	car_price = sum(hour.price for hour in known) / len(known)
	first = min(charging)
	after = [hour for hour in hours if hour.epoch > first and hour.epoch not in charging and hour.price is not None]
	need = paid = sun = 0.0
	refill = None
	for hour in after:
		if hour.refills:
			refill = hour.price
			break
		if hour.net_kwh < 0:
			sun += -hour.net_kwh * battery.charge_efficiency
		elif hour.price > car_price:
			from_battery = hour.net_kwh / battery.discharge_efficiency
			from_sun = min(sun, from_battery)
			sun -= from_sun
			need += from_battery - from_sun
			paid += (from_battery - from_sun) * hour.price
	if refill is None:
		refill = min((hour.price for hour in after), default=car_price)

	reserve = battery.min_soc + need / battery.capacity_kwh * 100.0
	limit = int(min(95, max(lowest, math.ceil(reserve / _STEP) * _STEP)))
	spare = max(0.0, (battery.soc - limit) / 100.0 * battery.capacity_kwh)
	refill_cost = 2 * battery.wear
	if sun < spare:
		refill_cost += refill / (battery.charge_efficiency * battery.discharge_efficiency)
	advice = {
		"limit": limit,
		"soc": round(battery.soc),
		"car_price": round(car_price, 2),
		"later_price": round(paid / need, 2) if need > 0 else None,
		"refill_price": round(refill_cost, 2),
		"spare_kwh": round(spare * battery.discharge_efficiency, 1),
	}
	if any(hour.refills for hour in known):
		reason = "filling"
	elif battery.soc < lowest + _STEP:
		reason = "empty"
	elif battery.soc < limit + _STEP:
		reason = "house" if need > 0 else "empty"
	elif refill_cost > car_price * _WORTH_IT:
		reason = "refill"
	else:
		reason = "spare"
	return {"use": reason == "spare", "reason": reason, **advice}
