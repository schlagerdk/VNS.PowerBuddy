from datetime import datetime

from sqlalchemy import Boolean, DateTime, Float, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from powerbuddy.database import Base


class PricePoint(Base):
    __tablename__ = "price_points"
    __table_args__ = (UniqueConstraint("timestamp", "area", name="uq_price_time_area"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    area: Mapped[str] = mapped_column(String(16), index=True)
    price_ore_per_kwh: Mapped[float] = mapped_column(Float)
    currency: Mapped[str] = mapped_column(String(8), default="DKK")
    source: Mapped[str] = mapped_column(String(64), default="energidataservice")


class AppSetting(Base):
    __tablename__ = "app_settings"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[str] = mapped_column(String(256))


class ChargerControl(Base):
    """What PowerBuddy has the EV charger do: one row, kept so it survives a restart."""

    __tablename__ = "charger_control"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    mode: Mapped[str] = mapped_column(String(16), default="normal")
    start_epoch: Mapped[float | None] = mapped_column(Float, nullable=True)
    end_epoch: Mapped[float | None] = mapped_column(Float, nullable=True)
    charge_mode: Mapped[int] = mapped_column(Integer, default=3)
    chip: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # Eco only: the highest price per kWh, in kr, the car charges at
    max_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    # A plan that repeats: the weekdays its window starts on, one bit each from Monday (1) to Sunday (64)
    repeat_days: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # A plan to be ready by its end: the energy it gives at least, what the car has had of it, and the charger's own
    # counter (Wh since the car was plugged in) when that was last read
    target_kwh: Mapped[float | None] = mapped_column(Float, nullable=True)
    charged_kwh: Mapped[float | None] = mapped_column(Float, nullable=True)
    counter_wh: Mapped[float | None] = mapped_column(Float, nullable=True)
    # The home battery's level, in percent, it may help the car down to; 100 keeps it out, None follows the battery plan
    battery_limit: Mapped[int | None] = mapped_column(Integer, nullable=True)
    previous_charge_mode: Mapped[int | None] = mapped_column(Integer, nullable=True)
    seen_car: Mapped[bool] = mapped_column(Boolean, default=False)
    expired: Mapped[bool] = mapped_column(Boolean, default=False)
    # The car got what it was to have: it stopped by itself, or the plan's energy was given
    finished: Mapped[bool | None] = mapped_column(Boolean, nullable=True)


class PowerSnapshot(Base):
    __tablename__ = "power_snapshots"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    grid_power_w: Mapped[float] = mapped_column(Float, default=0)
    load_power_w: Mapped[float] = mapped_column(Float, default=0)
    pv_power_w: Mapped[float] = mapped_column(Float, default=0)
    battery_power_w: Mapped[float] = mapped_column(Float, default=0)
    battery_soc: Mapped[float] = mapped_column(Float, default=0)
    # The electricity meter's own counters, when the inverter has a meter
    meter_import_wh: Mapped[float | None] = mapped_column(Float, nullable=True)
    meter_export_wh: Mapped[float | None] = mapped_column(Float, nullable=True)
    # The EV charger's own counter of all it has given, when it is connected
    car_wh: Mapped[float | None] = mapped_column(Float, nullable=True)


class StatsHour(Base):
    """One hour's energy (kWh) and the prices it had (øre per kWh, incl. VAT), for the statistics page."""

    __tablename__ = "stats_hours"

    # The hour's start, UTC
    hour: Mapped[datetime] = mapped_column(DateTime, primary_key=True)
    import_kwh: Mapped[float] = mapped_column(Float, default=0)
    export_kwh: Mapped[float] = mapped_column(Float, default=0)
    load_kwh: Mapped[float] = mapped_column(Float, default=0)
    pv_kwh: Mapped[float] = mapped_column(Float, default=0)
    # What would have been bought and sold with the panels but no battery
    no_battery_import_kwh: Mapped[float] = mapped_column(Float, default=0)
    no_battery_export_kwh: Mapped[float] = mapped_column(Float, default=0)
    # What the home battery was charged with, from the sun and from the grid; None until it is worked out
    battery_solar_kwh: Mapped[float | None] = mapped_column(Float, nullable=True)
    battery_grid_kwh: Mapped[float | None] = mapped_column(Float, nullable=True)
    # What the EV charger gave the car, part of load_kwh; None when it was not measured
    car_kwh: Mapped[float | None] = mapped_column(Float, nullable=True)
    # None until the hour's price is known
    import_price_ore: Mapped[float | None] = mapped_column(Float, nullable=True)
    export_price_ore: Mapped[float | None] = mapped_column(Float, nullable=True)


class PlanAction(Base):
    __tablename__ = "plan_actions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    date_key: Mapped[str] = mapped_column(String(10), index=True)
    start_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    end_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    action: Mapped[str] = mapped_column(String(16), default="hold")
    charge_power_w: Mapped[float | None] = mapped_column(Float, nullable=True)
    target_soc: Mapped[float | None] = mapped_column(Float, nullable=True)
    reason: Mapped[str] = mapped_column(String(256), default="")
    is_manual_override: Mapped[bool] = mapped_column(Boolean, default=False)


class SimulationPoint(Base):
    __tablename__ = "simulation_points"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    date_key: Mapped[str] = mapped_column(String(10), index=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    action: Mapped[str] = mapped_column(String(16), default="hold")
    projected_soc: Mapped[float] = mapped_column(Float, default=0)
    projected_grid_kwh: Mapped[float] = mapped_column(Float, default=0)


class PlannerKPI(Base):
    __tablename__ = "planner_kpis"
    __table_args__ = (UniqueConstraint("date_key", name="uq_planner_kpi_date"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    date_key: Mapped[str] = mapped_column(String(10), index=True)
    planned_grid_kwh: Mapped[float] = mapped_column(Float, default=0)
    actual_grid_kwh: Mapped[float] = mapped_column(Float, default=0)
    planned_peak_import_kwh: Mapped[float] = mapped_column(Float, default=0)
    actual_peak_import_kwh: Mapped[float] = mapped_column(Float, default=0)
    plan_error_ratio: Mapped[float] = mapped_column(Float, default=0)
    soc_at_peak_start: Mapped[float] = mapped_column(Float, default=0)
    expected_daily_consumption_kwh: Mapped[float] = mapped_column(Float, default=0)
    realized_daily_consumption_kwh: Mapped[float] = mapped_column(Float, default=0)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
