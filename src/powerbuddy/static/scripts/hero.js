		function pbT(key, params) {
			const catalog = window.PB_I18N || {};
			let text = Object.prototype.hasOwnProperty.call(catalog, key) ? catalog[key] : key;
			if (params) {
				Object.keys(params).forEach((name) => {
					text = text.split('{' + name + '}').join(String(params[name]));
				});
			}
			return text;
		}

		// The dashboard's own address, also from the statistics, which lie under it
		const pbBase = window.location.pathname.replace(/\/+$/, '').replace(/\/stats$/, '');

		function pbDecimal(value) {
			return String(value).replace('.', pbT('format.decimal'));
		}

		// Watts as "XXX W" under 1000, else "X,Y kW"
		function pbPower(watts) {
			const abs = Math.abs(Number(watts) || 0);
			if (abs < 1000) return `${Math.round(abs)} W`;
			return `${pbDecimal((Math.round(abs / 100) / 10).toFixed(1))} kW`;
		}

		// ?simulate=charge, discharge, sell, buy or car shows the live figures as they would look. Only the page shows
		// them: nothing is sent to the inverter or the charger, and the charger cannot be controlled meanwhile
		const pbEnergySimulation = (function () {
			const name = new URLSearchParams(window.location.search).get('simulate');
			const states = {
				charge: { pv_power_w: 5600, load_power_w: 800, battery_power_w: -4800, grid_power_w: 0, battery_soc: 46 },
				discharge: { pv_power_w: 0, load_power_w: 2100, battery_power_w: 2100, grid_power_w: 0, battery_soc: 64 },
				sell: { pv_power_w: 7400, load_power_w: 900, battery_power_w: -1500, grid_power_w: -5000, battery_soc: 92 },
				buy: { pv_power_w: 0, load_power_w: 3200, battery_power_w: 0, grid_power_w: 3200, battery_soc: 12 },
				car: {
					pv_power_w: 1200, load_power_w: 9400, battery_power_w: 0, grid_power_w: 8200, battery_soc: 40,
					charger_configured: true, charger_available: true, charger_car_connected: true, charger_charging: true,
					charger_power_w: 7200, charger_state: 'charging', charger_control: 'normal', charger_session_kwh: 6.4,
				},
			};
			return states[name] ? { name, values: states[name] } : null;
		})();

		// The live figures every five seconds, for whatever on the page shows them
		const pbLive = (function () {
			const listeners = [];
			let timer = null;

			async function refresh() {
				try {
					const res = await fetch('?action=inverter-realtime', { cache: 'no-store' });
					if (!res.ok) return;
					let data = await res.json();
					if (!data || data.ok === false) return;
					if (pbEnergySimulation) data = { ...data, ...pbEnergySimulation.values, is_backup_mode: false, charger_can_control: false };
					listeners.forEach((listener) => listener(data));
				} catch (_) {
					// Keep what is shown on a passing network error
				}
			}

			function on(listener) {
				listeners.push(listener);
				if (timer) return;
				refresh();
				timer = setInterval(refresh, 5000);
			}

			return { on, refresh };
		})();

		// The charger's card: what it does now and the plan it charges by. The dashboard adds its buttons and dialog
		const pbCharger = (function () {
			const pad = (value) => String(value).padStart(2, '0');

			function isoDay(date) {
				return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}`;
			}

			function dayText(date) {
				const now = new Date();
				const next = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1);
				if (isoDay(date) === isoDay(now)) return pbT('charger.today');
				if (isoDay(date) === isoDay(next)) return pbT('charger.tomorrow');
				return date.toLocaleDateString(document.documentElement.lang || 'da', { weekday: 'short', day: 'numeric', month: 'short' });
			}

			function clockText(date) {
				return date.toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' });
			}

			// Weekdays from Monday (0), named as the browser's language names them
			function weekdayName(day) {
				const name = new Date(2024, 0, 1 + day).toLocaleDateString(document.documentElement.lang || 'da', { weekday: 'short' }).replace(/\.$/, '');
				return name.charAt(0).toUpperCase() + name.slice(1);
			}

			function daysText(days) {
				const sorted = [...days].sort((a, b) => a - b);
				const key = sorted.join('');
				if (key === '0123456') return pbT('charger.days.all');
				if (key === '01234') return pbT('charger.days.weekdays');
				if (key === '56') return pbT('charger.days.weekend');
				return sorted.map((day) => weekdayName(day).toLowerCase()).join(', ');
			}

			// What the plan charges with, under the state: the mode, the battery and the chip
			function renderPlan(plan, data, chip) {
				plan.textContent = '';
				plan.hidden = !data.charger_charge_mode;
				if (plan.hidden) return;
				const mode = document.createElement('span');
				mode.className = 'pb-charger-plan-item';
				mode.innerHTML = `<svg viewBox="0 0 24 24" aria-hidden="true"><use href="#pb-i-${data.charger_charge_mode === 'eco' ? 'leaf' : 'bolt'}"></use></svg>`;
				mode.append(pbT(`charger.${data.charger_charge_mode}`));
				if (typeof data.charger_max_price === 'number') mode.append(` · ${pbT('charger.maxShort', { price: pbDecimal(data.charger_max_price.toFixed(2)) })}`);
				plan.appendChild(mode);
				if (typeof data.charger_battery_limit === 'number' && data.charger_battery_limit < 100) {
					const battery = document.createElement('span');
					battery.className = 'pb-charger-plan-item';
					battery.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><use href="#pb-i-battery"></use></svg>';
					battery.append(pbT('charger.batteryLeaves', { limit: data.charger_battery_limit }));
					plan.appendChild(battery);
				}
				if (chip) plan.appendChild(chip);
			}

			// Shows the card, or hides it when there is no charger; says whether it is shown
			function render(card, data, chip) {
				if (!card) return false;
				const wasHidden = card.hidden;
				card.hidden = !(data && data.charger_configured);
				if (wasHidden !== card.hidden) window.dispatchEvent(new Event('resize'));
				if (card.hidden) return false;

				const state = data.charger_state;
				const control = data.charger_control;
				const power = `${pbDecimal((Number(data.charger_power_w || 0) / 1000).toFixed(1))} kW`;
				let title = pbT(`charger.state.${state}`, { power });
				let meta = '';
				if (typeof data.charger_target_kwh === 'number') {
					// Ready by a time: that time leads until the car charges, and under it what it has had and what comes
					const end = new Date(data.charger_end_epoch * 1000);
					const had = pbDecimal(Number(data.charger_charged_kwh || 0).toFixed(1));
					const target = pbDecimal(String(data.charger_target_kwh));
					const amount = data.charger_charged_kwh ? pbT('charger.meta.amount', { energy: had, target }) : `${target} kWh`;
					// The day only when it is not the coming time of that name, as there is little room on a phone
					const by = end.getTime() - Date.now() <= 24 * 3600000
						? pbT('charger.meta.readyAt', { time: clockText(end) })
						: pbT('charger.meta.readyBy', { day: dayText(end).toLowerCase(), time: clockText(end) });
					if (state === 'ready_wait') title = by;
					let next = '';
					if (state === 'charging') next = by;
					else if (!data.charger_car_connected) next = pbT('charger.meta.noCar');
					else if (state === 'ready_wait' && data.charger_next_epoch) next = pbT('charger.meta.next', { time: clockText(new Date(data.charger_next_epoch * 1000)) });
					meta = next ? `${amount} · ${next}` : amount;
				} else if (control === 'scheduled' && data.charger_end_epoch) {
					const start = new Date(data.charger_start_epoch * 1000);
					const end = clockText(new Date(data.charger_end_epoch * 1000));
					if (state === 'scheduled') {
						title = `${clockText(start)}–${end}`;
						const repeats = Array.isArray(data.charger_repeat_days) && data.charger_repeat_days.length;
						if (repeats) meta = pbT('charger.meta.repeat', { day: dayText(start), days: daysText(data.charger_repeat_days) });
						else meta = pbT(data.charger_car_connected ? 'charger.meta.once' : 'charger.meta.onceNoCar', { day: dayText(start) });
					} else if (Array.isArray(data.charger_repeat_days) && data.charger_repeat_days.length) {
						meta = pbT('charger.meta.repeatUntil', { time: end, days: daysText(data.charger_repeat_days) });
					} else {
						meta = pbT('charger.meta.until', { time: end });
					}
				} else if (state === 'expired') {
					meta = pbT('charger.meta.expired');
				} else if (state === 'blocked') {
					meta = pbT('charger.meta.blocked');
				} else if (data.charger_car_connected && data.charger_session_kwh) {
					meta = pbT('charger.meta.session', { energy: pbDecimal(Number(data.charger_session_kwh).toFixed(1)) });
				}
				card.dataset.state = state;
				card.querySelector('#pbChargerState').textContent = title;
				card.querySelector('#pbChargerMeta').textContent = meta;
				renderPlan(card.querySelector('#pbChargerPlan'), data, chip);
				return true;
			}

			return { pad, isoDay, dayText, clockText, weekdayName, daysText, render };
		})();

		(function () {
			const ua = navigator.userAgent || '';
			if (ua.indexOf('Electron') >= 0) {
				document.body.classList.add('electron-performance');
			}
		})();

		(function () {
			// The price now changes with the hour; the statistics have none
			if (!document.querySelector('.hero-price')) return;
			let refreshTimerId = null;

			function getMsUntilNextHourlyRefresh() {
				const now = new Date();
				const next = new Date(now);
				next.setMinutes(0, 2, 0);

				if (next <= now) {
					next.setHours(next.getHours() + 1);
				}

				return Math.max(0, next.getTime() - now.getTime());
			}

			function scheduleNextHourlyRefresh() {
				if (refreshTimerId) {
					window.clearTimeout(refreshTimerId);
				}

				const delayMs = getMsUntilNextHourlyRefresh();
				refreshTimerId = window.setTimeout(() => {
					window.location.reload();
				}, delayMs);
			}

			scheduleNextHourlyRefresh();

			document.addEventListener('visibilitychange', () => {
				if (!document.hidden) {
					scheduleNextHourlyRefresh();
				}
			});
		})();

		(function () {
			if (!document.getElementById('pbNetStat')) return;
			const round1 = (n) => Math.round(n * 10) / 10;
			const toDa = (n) => pbDecimal(round1(n).toFixed(1));
			const formatPower = pbPower;
			const asNum = (v) => {
				const n = Number(v);
				return Number.isFinite(n) ? n : 0;
			};
			const defaultReserveMinSoc = 5;

			let batteryDisplayMode = 'percent';
			let latestBatterySoc = 0;
			let latestBatteryEtaMinutes = null;
			let latestBatteryFlowText = pbT('hero.standby');
			let latestBatteryClockLabel = '';
			let latestBatteryPowerW = 0;
			let latestBatteryCapacityKwh = null;

			function formatEtaMinutes(totalMinutes) {
				const safeMinutes = Math.max(0, Math.round(totalMinutes));
				const hours = Math.floor(safeMinutes / 60);
				const minutes = safeMinutes % 60;
				return pbT('battery.etaFormat', { h: hours, m: minutes });
			}

			function formatClockFromNow(totalMinutes) {
				if (!Number.isFinite(totalMinutes) || totalMinutes < 0) return null;
				const safeMinutes = Math.max(0, Math.round(totalMinutes));
				const target = new Date(Date.now() + (safeMinutes * 60000));
				const hh = String(target.getHours()).padStart(2, '0');
				const mm = String(target.getMinutes()).padStart(2, '0');
				const dayOffset = safeMinutes > 1440 ? Math.floor(safeMinutes / 1440) : 0;
				const dayOffsetText = dayOffset === 0 ? '' : ` ${dayOffset > 0 ? `+${dayOffset}` : String(dayOffset)}`;
				return `${hh}:${mm}${dayOffsetText}`;
			}

			function pickNested(obj, path) {
				let cur = obj;
				for (let i = 0; i < path.length; i += 1) {
					if (!cur || typeof cur !== 'object' || !(path[i] in cur)) {
						return null;
					}
					cur = cur[path[i]];
				}
				return cur;
			}

			function normalizeCapacityToKwh(rawValue) {
				const value = asNum(rawValue);
				if (!Number.isFinite(value) || value <= 0) return null;
				if (value > 200) {
					return value / 1000;
				}
				return value;
			}

			function resolveBatteryCapacityKwh(data) {
				const directCandidates = [
					data && data.battery_capacity_kwh,
					data && data.battery_capacity_wh,
					data && data.battery_capacity,
					data && data.battery_capacity_maximum,
					data && data.capacity_maximum,
					data && data.designed_capacity,
					data && data.capacity
				];

				for (let i = 0; i < directCandidates.length; i += 1) {
					const normalized = normalizeCapacityToKwh(directCandidates[i]);
					if (normalized) return normalized;
				}

				const froniusController =
					pickNested(data, ['Body', 'Data', '0', 'Controller']) ||
					pickNested(data, ['body', 'data', '0', 'controller']);
				if (froniusController) {
					const froniusCandidates = [
						froniusController.Capacity_Maximum,
						froniusController.DesignedCapacity
					];
					for (let i = 0; i < froniusCandidates.length; i += 1) {
						const normalized = normalizeCapacityToKwh(froniusCandidates[i]);
						if (normalized) return normalized;
					}
				}

				return null;
			}

			function resolveReserveMinSoc(data) {
				const candidates = [
					data && data.reserve_min_soc,
					data && data.reserve_soc,
					data && data.min_soc,
					data && data.battery_min_soc,
					data && data.battery_reserve_soc
				];
				for (let i = 0; i < candidates.length; i += 1) {
					const value = asNum(candidates[i]);
					if (value >= 0 && value <= 95) return value;
				}
				return defaultReserveMinSoc;
			}

			function computeEtaMinutesFromPower(soc, batteryPowerW, batteryCapacityKwh, reserveMinSoc) {
				if (!Number.isFinite(batteryCapacityKwh) || batteryCapacityKwh <= 0) {
					return null;
				}

				const absPowerW = Math.abs(batteryPowerW);
				if (!Number.isFinite(absPowerW) || absPowerW < 50) {
					return null;
				}

				const powerKw = absPowerW / 1000;
				if (powerKw <= 0) {
					return null;
				}

				if (batteryPowerW < -10 && soc < 100) {
					const energyToFullKwh = ((100 - soc) / 100) * batteryCapacityKwh;
					const hoursToFull = energyToFullKwh / powerKw;
					const minutesToFull = hoursToFull * 60;
					return Number.isFinite(minutesToFull) && minutesToFull >= 0 ? minutesToFull : null;
				}

				if (batteryPowerW > 10 && soc > reserveMinSoc) {
					const energyToReserveKwh = ((soc - reserveMinSoc) / 100) * batteryCapacityKwh;
					const hoursToReserve = energyToReserveKwh / powerKw;
					const minutesToReserve = hoursToReserve * 60;
					return Number.isFinite(minutesToReserve) && minutesToReserve >= 0 ? minutesToReserve : null;
				}

				return null;
			}

			function getBatteryPrimaryDisplayText() {
				if (batteryDisplayMode === 'percent') {
					return `${Math.round(latestBatterySoc)}%`;
				}

				if (batteryDisplayMode === 'power-capacity') {
					if (latestBatteryCapacityKwh !== null) {
						const storedKwh = Math.max(0, (latestBatteryCapacityKwh * latestBatterySoc) / 100);
						return `${toDa(storedKwh)} kWh`;
					}
					return `${Math.round(latestBatterySoc)}%`;
				}

				if (latestBatteryEtaMinutes === null) {
					return pbT('battery.timeUnknown');
				}

				return formatEtaMinutes(latestBatteryEtaMinutes);
			}

			function renderBatteryPrimaryValue() {
				const displayValue = getBatteryPrimaryDisplayText();
				const isTimeMode = batteryDisplayMode === 'time';
				const isPowerCapacityMode = batteryDisplayMode === 'power-capacity';
				const secondaryLine = isTimeMode
					? (latestBatteryClockLabel || pbT('battery.emptyFullUnknown'))
					: (isPowerCapacityMode
						? (latestBatteryCapacityKwh !== null ? pbT('battery.capacity', { value: toDa(latestBatteryCapacityKwh) }) : pbT('battery.capacityUnknown'))
						: latestBatteryFlowText);

				setText('pbBatteryValue', displayValue);
				setText('pbBatteryMeta', secondaryLine);
				setText('pbBatteryBadgeSoc', displayValue);
				setText('pbBatteryBadgeFlow', secondaryLine);
			}

			function toggleBatteryDisplayMode() {
				if (batteryDisplayMode === 'percent') {
					batteryDisplayMode = 'time';
				} else if (batteryDisplayMode === 'time') {
					batteryDisplayMode = 'power-capacity';
				} else {
					batteryDisplayMode = 'percent';
				}
				renderBatteryPrimaryValue();
			}

			function bindBatteryToggle(el) {
				if (!el) return;
				el.style.cursor = 'pointer';
				el.title = pbT('battery.toggleTitle');
				el.addEventListener('click', function (event) {
					event.preventDefault();
					event.stopPropagation();
					toggleBatteryDisplayMode();
				});
			}

			const cls = {
				net: ['net-import', 'net-export', 'net-idle'],
				battery: ['battery-charge', 'battery-discharge', 'battery-idle']
			};

			function setClass(el, allClasses, nextClass) {
				if (!el) return;
				allClasses.forEach(c => el.classList.remove(c));
				if (nextClass) el.classList.add(nextClass);
			}

			function setText(id, text) {
				const el = document.getElementById(id);
				if (el) el.textContent = text;
			}

			function asBool(value) {
				if (typeof value === 'boolean') return value;
				if (typeof value === 'number') return value !== 0;
				const text = String(value || '').trim().toLowerCase();
				return text === '1' || text === 'true' || text === 'yes' || text === 'on';
			}

			function setDisplay(id, display) {
				const el = document.getElementById(id);
				if (el) el.style.display = display;
			}

			function updateWattpilotRealtime(data) {
				const chargerAvailable = data && data.charger_available === true;
				const chargerCharging = asBool(data && data.charger_charging);
				const chargerPowerRaw = Math.max(0, asNum(data && data.charger_power_w));
				const chargerPowerW = (chargerPowerRaw > 0 && chargerPowerRaw < 50) ? (chargerPowerRaw * 1000) : chargerPowerRaw;
				const shouldShow = chargerAvailable && (chargerCharging || chargerPowerW >= 150);
				const shouldShowInline = chargerPowerW > 0;

				if (!shouldShow) {
					setDisplay('pbEvBadge', 'none');
					setDisplay('pbEvInline', 'none');
					return;
				}

				const kwText = `${pbDecimal((chargerPowerW / 1000).toFixed(1))} kW`;

				setText('pbEvBadgeValue', kwText);
				setText('pbEvInlineValue', kwText);
				setDisplay('pbEvBadge', 'inline-flex');
				setDisplay('pbEvInline', shouldShowInline ? 'inline-flex' : 'none');
			}

			function updateHeroRealtime(data) {
				const pvPowerW = asNum(data && data.pv_power_w);
				const batterySoc = asNum(data && data.battery_soc);
				const batteryPowerW = asNum(data && data.battery_power_w);
				const loadPowerW = asNum(data && data.load_power_w);
				const gridPowerW = asNum(data && data.grid_power_w);
				const batteryCapacityKwh = resolveBatteryCapacityKwh(data);
				const reserveMinSoc = resolveReserveMinSoc(data);

				const isBackupMode = asBool(data && data.is_backup_mode);
				const gridArrow = gridPowerW > 0 ? '↓' : (gridPowerW < 0 ? '↑' : '•');
				const gridLabel = isBackupMode ? `⚠️ ${pbT('hero.backup')}` : pbT(gridPowerW > 0 ? 'hero.buying' : (gridPowerW < 0 ? 'hero.selling' : 'hero.standby'));
				const gridClass = gridPowerW > 0 ? 'net-import' : (gridPowerW < 0 ? 'net-export' : 'net-idle');

				const batteryCharging = batteryPowerW < -10;
				const batteryDischarging = batteryPowerW > 10;
				const battArrow = batteryCharging ? '↑' : (batteryDischarging ? '↓' : '');
				const battLabel = pbT(batteryCharging ? 'hero.charging' : (batteryDischarging ? 'hero.discharging' : 'hero.standby'));
				const battClass = batteryCharging ? 'battery-charge' : (batteryDischarging ? 'battery-discharge' : 'battery-idle');

				latestBatterySoc = batterySoc;
				latestBatteryPowerW = batteryPowerW;
				latestBatteryCapacityKwh = Number.isFinite(batteryCapacityKwh) && batteryCapacityKwh > 0 ? batteryCapacityKwh : null;
				latestBatteryEtaMinutes = computeEtaMinutesFromPower(batterySoc, batteryPowerW, batteryCapacityKwh, reserveMinSoc);
				latestBatteryFlowText = batteryCharging || batteryDischarging
					? `${battArrow} ${battLabel} ${formatPower(Math.abs(batteryPowerW))}`
					: battLabel;
				latestBatteryClockLabel = '';
				if (latestBatteryEtaMinutes !== null) {
					const clockText = formatClockFromNow(latestBatteryEtaMinutes);
					if (clockText) {
						if (batteryDischarging) {
							latestBatteryClockLabel = pbT('battery.emptyAt', { time: clockText });
						} else if (batteryCharging) {
							latestBatteryClockLabel = pbT('battery.fullAt', { time: clockText });
						}
					}
				}

				// When islanded, Fronius confirms backup mode and there is no grid value to show.
				const gridNetDisplay = isBackupMode ? '' : (gridPowerW === 0 ? '–' : `${gridArrow} ${formatPower(Math.abs(gridPowerW))}`);

				setText('pbNetValue', gridNetDisplay);
				const netIcon = document.getElementById('pbNetIcon');
				if (netIcon) netIcon.setAttribute('href', isBackupMode ? '#pb-i-grid-off' : '#pb-i-grid');
				setText('pbNetMeta', gridLabel);
				const netMeta = document.getElementById('pbNetMeta');
				if (netMeta) netMeta.classList.toggle('is-backup-mode', isBackupMode);
				setText('pbSolarValue', formatPower(Math.max(0, pvPowerW)));
				setText('pbSolarMeta', pbT(pvPowerW >= 10 ? 'hero.producing' : 'hero.noSun'));
				setText('pbConsumptionValue', formatPower(Math.max(0, loadPowerW)));
				// Where most of the consumption comes from right now
				const sources = [['grid', gridPowerW], ['battery', batteryPowerW], ['sun', pvPowerW]];
				const source = sources.reduce((most, next) => (next[1] > most[1] ? next : most))[0];
				const sourceTexts = { grid: pbT('hero.source.grid'), battery: pbT('hero.source.battery'), sun: pbT('hero.source.solar') };
				setText('pbConsumptionSource', sourceTexts[source]);
				const consumptionStat = document.getElementById('pbConsumptionSource')?.closest('.hero-energy-stat');
				if (consumptionStat) consumptionStat.dataset.source = source;
				const batteryLevel = document.querySelector('#pbBatteryStat .pb-battery-level');
				if (batteryLevel && Number.isFinite(batterySoc)) {
					const soc = Math.min(100, Math.max(0, batterySoc));
					batteryLevel.setAttribute('width', (12.7 * Math.max(soc, 4) / 100).toFixed(2));
				}
				renderBatteryPrimaryValue();

				setText('pbNetBadgeValue', gridNetDisplay);
				setText('pbSolarBadgeValue', formatPower(Math.max(0, pvPowerW)));
				setText('pbConsumptionBadgeValue', formatPower(Math.max(0, loadPowerW)));

				setClass(document.getElementById('pbNetStat'), cls.net, gridClass);
				setClass(document.getElementById('pbNetBadge'), cls.net, gridClass);
				setClass(document.getElementById('pbBatteryStat'), cls.battery, battClass);
				setClass(document.getElementById('pbBatteryBadge'), cls.battery, battClass);
				updateWattpilotRealtime(data);
				// The dashboard adds the charger's buttons; the key figures only show its card
				if (typeof window.powerBuddyUpdateCharger === 'function') window.powerBuddyUpdateCharger(data);
				else pbCharger.render(document.getElementById('pbCharger'), data, null);
			}

			bindBatteryToggle(document.getElementById('pbBatteryStat'));
			bindBatteryToggle(document.getElementById('pbBatteryValue'));
			bindBatteryToggle(document.getElementById('pbBatteryMeta'));
			bindBatteryToggle(document.getElementById('pbBatteryBadge'));
			bindBatteryToggle(document.getElementById('pbBatteryBadgeSoc'));
			bindBatteryToggle(document.getElementById('pbBatteryBadgeFlow'));

			pbLive.on(updateHeroRealtime);
		})();

		// ?pbMode=flow: the energy as a drawing. The inverter in the middle, the sun above, the grid to the left, the
		// battery to the right, the house below and the car's charger below to the right while a car is plugged in
		(function () {
			const holder = document.querySelector('.pb-flow');
			if (!holder) return;
			const svg = holder.querySelector('.pb-flow-drawing');
			const ns = 'http://www.w3.org/2000/svg';
			// Below this a frame gets the narrow drawing: the same points closer together, so the text stays readable
			const narrowBelow = 560;
			const idleBelow = 10;
			const radius = 34;
			const hub = 24;
			let lastData = null;
			let lastLayout = '';
			// The height the overview has room for, if it says so: the rows then spread out to fill it, up to half again
			let space = 0;
			// &static=1: the lines stand still and only their arrows show the way, so nothing is redrawn between updates.
			// Electron without a GPU draws every frame on the CPU, so there it stands still unless &static=0 asks otherwise
			const still = new URLSearchParams(window.location.search).get('static');
			if (still === '1' || (still !== '0' && (navigator.userAgent || '').indexOf('Electron') >= 0)) holder.classList.add('is-static');

			function node(tag, attributes, parent) {
				const element = document.createElementNS(ns, tag);
				Object.entries(attributes || {}).forEach(([name, value]) => element.setAttribute(name, value));
				if (parent) parent.appendChild(element);
				return element;
			}

			// The drawing's own units: a narrower drawing makes everything larger in the same frame
			function geometry(narrow, pixelWidth) {
				const width = narrow ? 360 : 560;
				const middle = width / 2;
				const side = narrow ? 62 : 96;
				const natural = 515;
				const room = space ? (space * width) / pixelWidth : 0;
				const extra = Math.max(0, Math.min(room - natural, natural / 2));
				const solar = 112 + extra * 0.15;
				const middleRow = 232 + extra * 0.5;
				const lowRow = 392 + extra * 0.85;
				return {
					width,
					height: natural + extra,
					inverter: { x: middle, y: middleRow },
					solar: { x: middle, y: solar, text: 'above' },
					grid: { x: side, y: middleRow },
					battery: { x: width - side, y: middleRow },
					house: { x: middle, y: lowRow },
					car: { x: width - side, y: lowRow },
				};
			}

			// What each point shows now: its value, a short status, its colour and which way the energy runs
			function points(data) {
				const num = (value) => (Number.isFinite(Number(value)) ? Number(value) : 0);
				const solar = num(data.pv_power_w);
				const grid = num(data.grid_power_w);
				const battery = num(data.battery_power_w);
				const soc = Math.min(100, Math.max(0, num(data.battery_soc)));
				const chargerRaw = Math.max(0, num(data.charger_power_w));
				const charger = chargerRaw > 0 && chargerRaw < 50 ? chargerRaw * 1000 : chargerRaw;
				const carCharging = data.charger_charging === true || charger >= 150;
				const showCar = data.charger_configured === true && (data.charger_car_connected === true || carCharging);
				// The house alone: the meter's load has the car in it
				const house = Math.max(0, num(data.load_power_w) - (showCar ? charger : 0));
				const backup = data.is_backup_mode === true;
				const sources = [['grid', grid], ['battery', battery], ['solar', solar]];
				const source = sources.reduce((most, next) => (next[1] > most[1] ? next : most))[0];
				const result = {
					solar: {
						icon: 'pb-i-sun', label: pbT('hero.solar'), watts: solar, accent: 'solar', way: 'in',
						status: pbT(solar >= idleBelow ? 'hero.producing' : 'hero.noSun'),
					},
					grid: {
						icon: backup ? 'pb-i-grid-off' : 'pb-i-grid', label: pbT('hero.net'), watts: backup ? 0 : grid,
						accent: grid > 0 ? 'import' : 'export', way: grid > 0 ? 'in' : 'out',
						status: backup ? pbT('hero.backup') : pbT(grid >= idleBelow ? 'hero.buying' : (grid <= -idleBelow ? 'hero.selling' : 'hero.standby')),
					},
					battery: {
						icon: 'pb-i-battery', label: pbT('hero.battery'), watts: battery, soc,
						accent: battery > 0 ? 'import' : 'export', way: battery > 0 ? 'in' : 'out',
						status: pbT(battery <= -idleBelow ? 'flow.batteryCharging' : (battery >= idleBelow ? 'hero.discharging' : 'hero.standby')),
					},
					house: {
						icon: 'pb-i-home', label: pbT('hero.consumption'), watts: house, accent: 'house', way: 'out',
						status: pbT(`hero.source.${source}`),
					},
				};
				if (showCar) {
					result.car = {
						icon: 'pb-i-car', label: pbT('charger.title'), watts: carCharging ? charger : 0, accent: 'car', way: 'out',
						status: carCharging ? pbT('hero.charging') : pbT(`charger.state.${data.charger_state || 'ready'}`, { power: pbPower(charger) }),
					};
				}
				return result;
			}

			function drawPoint(layer, key, point, at, inverter, width) {
				const idle = Math.abs(point.watts) < idleBelow;
				const group = node('g', { class: `pb-flow-point is-${idle ? 'idle' : point.accent}`, 'data-point': key }, layer);
				// The line from the point's edge to the inverter's, drawn the way the energy runs
				const dx = inverter.x - at.x;
				const dy = inverter.y - at.y;
				const length = Math.hypot(dx, dy) || 1;
				const from = { x: at.x + (dx / length) * radius, y: at.y + (dy / length) * radius };
				const to = { x: inverter.x - (dx / length) * hub, y: inverter.y - (dy / length) * hub };
				const [start, end] = point.way === 'in' ? [from, to] : [to, from];
				node('path', { class: 'pb-flow-track', d: `M${start.x} ${start.y}L${end.x} ${end.y}` }, group);
				node('path', { class: `pb-flow-line${idle ? '' : ' is-running'}`, d: `M${start.x} ${start.y}L${end.x} ${end.y}` }, group);
				if (!idle) {
					// An arrow halfway, pointing the way the energy runs
					const angle = (Math.atan2(end.y - start.y, end.x - start.x) * 180) / Math.PI;
					const midX = (start.x + end.x) / 2;
					const midY = (start.y + end.y) / 2;
					node('path', { class: 'pb-flow-arrow', d: 'M-5 -6L3 0L-5 6', transform: `translate(${midX} ${midY}) rotate(${angle})` }, group);
				}

				node('circle', { class: 'pb-flow-chip', cx: at.x, cy: at.y, r: radius }, group);
				if (key === 'battery') {
					// The charge as a ring round the icon, from the top and clockwise
					const ring = radius + 5;
					const around = 2 * Math.PI * ring;
					node('circle', { class: 'pb-flow-ring-track', cx: at.x, cy: at.y, r: ring }, group);
					node('circle', {
						class: 'pb-flow-ring', cx: at.x, cy: at.y, r: ring,
						'stroke-dasharray': `${(around * point.soc) / 100} ${around}`,
						transform: `rotate(-90 ${at.x} ${at.y})`,
					}, group);
				}
				node('use', { class: 'pb-flow-icon', href: `#${point.icon}`, x: at.x - 15, y: at.y - 15, width: 30, height: 30 }, group);

				// Name, value and status: above the sun, below every other point (below the battery's ring)
				const lines = [
					['pb-flow-name', key === 'battery' ? `${point.label} · ${Math.round(point.soc)}%` : point.label],
					// Under the idle limit nothing moves, so no number either: a dash, as the dashboard shows for the grid
					['pb-flow-value', idle ? '–' : pbPower(point.watts)],
					['pb-flow-status', point.status],
				];
				const steps = [0, 25, 45];
				const top = at.text === 'above' ? at.y - radius - 70 : at.y + radius + 24;
				lines.forEach(([className, text], index) => {
					const label = node('text', { class: className, x: at.x, y: top + steps[index] + 14, 'text-anchor': 'middle' }, group);
					label.textContent = text;
					// A long status near the edge moves in rather than leaving the drawing
					const half = label.getComputedTextLength() / 2;
					const x = Math.min(width - 4 - half, Math.max(4 + half, at.x));
					if (x !== at.x) label.setAttribute('x', x);
				});
			}

			function draw() {
				const width = holder.getBoundingClientRect().width;
				// A frame that is hidden has no width; it is drawn when it is shown
				if (!width || !lastData) return;
				const narrow = width < narrowBelow;
				const at = geometry(narrow, width);
				lastLayout = narrow ? 'narrow' : 'wide';
				holder.dataset.layout = lastLayout;
				svg.setAttribute('viewBox', `0 0 ${at.width} ${at.height}`);
				svg.textContent = '';
				const layer = node('g', {}, svg);
				const shown = points(lastData);
				Object.keys(shown).forEach((key) => drawPoint(layer, key, shown[key], at[key], at.inverter, at.width));
				const inverter = node('g', { class: 'pb-flow-inverter' }, layer);
				node('circle', { cx: at.inverter.x, cy: at.inverter.y, r: hub }, inverter);
				node('use', { href: '#pb-i-bolt', x: at.inverter.x - 12, y: at.inverter.y - 12, width: 24, height: 24 }, inverter);
			}

			// The price's level in short words, from the level the server gave it
			const price = holder.querySelector('.pb-flow-price');
			const level = ['success', 'info', 'warning', 'danger'].find((name) => price && price.classList.contains(`alert-${name}`));
			const levelKeys = { success: 'flow.price.low', info: 'flow.price.medium', warning: 'flow.price.high', danger: 'flow.price.peak' };
			if (level) price.querySelector('.pb-flow-price-level').textContent = pbT(levelKeys[level]);

			pbLive.on((data) => {
				lastData = data;
				draw();
			});
			// With room given, the rows depend on the width too; without, only the layout does
			window.addEventListener('resize', () => {
				const width = holder.getBoundingClientRect().width;
				if (width && (space || (width < narrowBelow ? 'narrow' : 'wide') !== lastLayout)) draw();
			});
			// The overview says when a hidden frame is shown (on a phone), and may say how high the drawing may grow
			window.addEventListener('message', (event) => {
				if (event.source !== window.parent || !event.data) return;
				if (event.data.type === 'powerbuddy-modal-opened') {
					draw();
					pbLive.refresh();
				} else if (event.data.type === 'powerbuddy-flow-space') {
					space = Math.max(0, Number(event.data.height) || 0);
					draw();
				}
			});
		})();
