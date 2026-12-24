(function () {
	const byId = (id) => document.getElementById(id);
	const locale = { da: 'da-DK', en: 'en-GB', de: 'de-DE' }[window.PB_LANG] || 'da-DK';
	const query = new URLSearchParams(window.location.search);
	const mode = query.get('pbMode');
	const embedded = mode === 'embed' || mode === 'compact';
	const dashboardUrl = `/powerbuddy${embedded ? `?pbMode=${mode}` : ''}`;
	const content = byId('content');
	const message = byId('message');
	const chart = byId('chart');
	const toggles = Array.from(document.querySelectorAll('[data-view]'));
	const unitToggles = Array.from(document.querySelectorAll('[data-unit]'));

	let data = null;
	let view = 'days';
	// What the chart shows: the bill in kr, or what the house used in kWh
	let unit = 'kr';
	// The month on the card. The days, which are in data, follow when they have been fetched
	let shown = null;
	let request = 0;

	function pbT(key, params) {
		const catalog = window.PB_I18N || {};
		let text = Object.prototype.hasOwnProperty.call(catalog, key) ? catalog[key] : key;
		Object.entries(params || {}).forEach(([name, value]) => {
			text = text.split(`{${name}}`).join(String(value));
		});
		return text;
	}

	function number(value, decimals) {
		// -0.2 kr. is shown as 0, not as -0
		const rounded = Number(value.toFixed(decimals)) || 0;
		return rounded.toLocaleString(locale, { minimumFractionDigits: decimals, maximumFractionDigits: decimals });
	}

	const kr = (value) => `${number(value, Math.abs(value) < 100 ? 2 : 0)}\u00a0kr`;
	const hasCar = () => data.months.some((row) => row.car_kwh !== null);
	const hasBattery = () => data.months.some((row) => row.battery_kwh > 0);
	const kwh = (value) => `${number(value, value < 100 ? 1 : 0)} kWh`;

	function dateText(key, options) {
		const [year, month, day] = key.split('-').map(Number);
		const text = new Date(year, month - 1, day || 1).toLocaleDateString(locale, options);
		return text.charAt(0).toUpperCase() + text.slice(1);
	}

	function show(id, text, tone) {
		const element = byId(id);
		element.textContent = text;
		['good', 'fair', 'bad'].forEach((name) => element.classList.toggle(`is-${name}`, name === tone));
	}

	// A line of two parts: on a wide page they stand under each other, without the comma between them
	function showParts(id, text) {
		byId(id).replaceChildren(...text.split(', ').flatMap((part, index) => {
			const piece = document.createElement('span');
			piece.className = 'part';
			piece.textContent = part;
			if (index === 0) return [piece];
			const comma = document.createElement('span');
			comma.className = 'comma';
			comma.textContent = ', ';
			return [comma, piece];
		}));
	}

	// Money paid is never green, however cheap it was: amber, or red when it is dear
	function paidTone(value, reference, limit) {
		if (value === null || reference === null || !(reference > 0)) return '';
		return value <= reference * limit ? 'fair' : 'bad';
	}

	const savedTone = (value) => (Math.abs(value) < 0.5 ? '' : value > 0 ? 'good' : 'bad');

	// A month: red from 1,000 kr
	function monthTone(row) {
		if (row.bill_kr < 0) return 'good';
		return row.bill_kr < 1000 ? 'fair' : 'bad';
	}

	// A day: against the month's other days. The newest one may not be over, so it is not judged
	function dayTone(row) {
		if (row.bill_kr < 0) return 'good';
		if (row === newestDay()) return '';
		return paidTone(row.bill_kr, average('bill_kr'), 1.15);
	}

	const newestDay = () => (data.month === data.months[data.months.length - 1].key ? data.days[data.days.length - 1] : null);
	const billTone = (row) => (view === 'days' ? dayTone(row) : monthTone(row));
	const monthText = (key) => dateText(key, { month: 'long', year: 'numeric' });
	const periodText = (row) => (view === 'days'
		? dateText(row.key, { weekday: 'long', day: 'numeric', month: 'long' })
		: monthText(row.key));

	function showMessage(text, link) {
		message.textContent = text;
		if (link) {
			const anchor = document.createElement('a');
			anchor.href = dashboardUrl;
			anchor.textContent = pbT('stats.openDashboard');
			message.appendChild(anchor);
		}
		message.hidden = false;
		content.hidden = true;
	}

	// Under a figure of the running month: how far it is on its way to what it may end at
	function renderForecast(value, soFar, end, text) {
		const old = value.parentElement.querySelector('.forecast');
		if (old) old.remove();
		if (!end) return;
		const box = document.createElement('div');
		box.className = 'forecast';
		const bar = document.createElement('div');
		bar.className = 'forecast-bar';
		bar.setAttribute('aria-hidden', 'true');
		const part = document.createElement('i');
		part.style.width = `${Math.max(0, Math.min(100, (soFar / end) * 100))}%`;
		// The figure's own colour
		part.style.background = getComputedStyle(value).color;
		bar.appendChild(part);
		const line = document.createElement('div');
		line.className = 'forecast-text';
		const amount = document.createElement('strong');
		// Whole numbers only: it is an estimate
		amount.textContent = pbT('stats.about', { amount: `${number(end, 0)}\u00a0${text === kr ? 'kr' : 'kWh'}` });
		line.append(`${pbT('stats.forecast')} `, amount);
		box.append(bar, line);
		value.after(box);
	}

	function renderSummary(row) {
		show('bill', kr(row.bill_kr), monthTone(row));
		const forecast = data.forecast && data.forecast.key === row.key ? data.forecast : null;
		byId('billLabel').textContent = pbT(data.running === row.key ? 'stats.billSoFar' : 'stats.bill');
		byId('billMeta').textContent = pbT('stats.afterSale', { net: kr(row.net_kr) });
		byId('withoutMeta').textContent = pbT('stats.without', { without: kr(row.without_kr) });
		show('bought', kwh(row.import_kwh), monthTone(row));
		showParts('boughtMeta', row.paid_price_kr === null || row.average_price_kr === null
			? ''
			: pbT('stats.boughtMeta', { paid: number(row.paid_price_kr, 2), average: number(row.average_price_kr, 2) }));
		byId('sold').textContent = kwh(row.export_kwh);
		byId('soldMeta').textContent = pbT('stats.soldMeta', { earned: kr(row.earned_kr) });
		byId('solar').textContent = kwh(row.pv_kwh);
		byId('carFigure').hidden = !hasCar();
		byId('summary').classList.toggle('has-car', hasCar());
		byId('batteryFigure').hidden = !hasBattery();
		byId('summary').classList.toggle('has-battery', hasBattery());
		byId('battery').textContent = kwh(row.battery_kwh);
		byId('batteryGrid').textContent = pbT('stats.batteryGrid', { energy: kwh(row.battery_grid_kwh), cost: kr(row.battery_bill_kr) });
		byId('batterySolar').textContent = pbT('stats.batterySolar', { energy: kwh(row.battery_solar_kwh) });
		byId('car').textContent = row.car_kwh === null ? '–' : kwh(row.car_kwh);
		byId('carMeta').textContent = row.car_kwh === null
			? pbT('stats.carNotMeasured')
			: pbT('stats.carMeta', { cost: kr(row.car_bill_kr) });
		show('saved', kr(row.saved_kr), savedTone(row.saved_kr));
		// The battery's part is the rest, so that the two rounded amounts add up to the one above them
		const solar = Math.round(row.solar_saved_kr);
		const battery = Math.round(row.saved_kr) - solar;
		byId('solarMeta').textContent = pbT('stats.solarMeta', { worth: number(solar, 0) });
		showParts('savedMeta', pbT('stats.savedMeta', { solar: number(solar, 0), battery: number(battery, 0) }));
		[
			['bill', 'bill_kr', kr], ['bought', 'import_kwh', kwh], ['sold', 'export_kwh', kwh], ['solar', 'pv_kwh', kwh],
			['saved', 'saved_kr', kr], ['battery', 'battery_kwh', kwh], ['car', 'car_kwh', kwh],
		].forEach(([id, field, text]) => renderForecast(byId(id), row[field], forecast && forecast[field], text));
		renderCompare(row);
		byId('note').textContent = `${pbT('stats.note')} ${pbT('stats.colors')} ${pbT('stats.energyNote')}`
			+ (forecast ? ` ${pbT('stats.forecastNote')}` : '')
			+ (hasBattery() ? ` ${pbT('stats.batteryNote')}` : '')
			+ (hasCar() ? ` ${pbT('stats.carNote')}` : '')
			+ (row.unpriced_hours ? ` ${pbT('stats.unpriced', { hours: row.unpriced_hours })}` : '');
		byId('note').classList.toggle('is-needed', row.unpriced_hours > 0);
	}

	// Against the same month a year before: what was used and paid is best low, the sun and the savings best high
	function renderCompare(row) {
		const before = row.last_year;
		byId('compare').hidden = !before;
		if (!before) return;
		byId('compareTitle').textContent = pbT(data.running === row.key ? 'stats.compareSoFar' : 'stats.compare', { month: window.PB_LANG === 'da' ? monthText(before.key).toLowerCase() : monthText(before.key) });
		byId('compareItems').replaceChildren(...[
			['stats.used', 'load_kwh', kwh, -1],
			['stats.bill', 'bill_kr', kr, -1],
			['stats.solar', 'pv_kwh', kwh, 1],
			['stats.saved', 'saved_kr', kr, 1],
		].map(([name, field, text, better]) => {
			const change = row[field] - before[field];
			// Energy in percent, and money in kr
			const percent = field.endsWith('_kwh') && before[field] >= 1;
			const size = percent ? Math.abs(change / before[field]) * 100 : Math.abs(change);
			const same = size < 0.5;
			const amount = percent ? `${number(size, 0)}\u00a0%` : text(Math.abs(change));
			const item = document.createElement('div');
			const label = document.createElement('div');
			label.className = 'label';
			label.textContent = pbT(name);
			const value = document.createElement('div');
			value.className = 'compare-value';
			if (!same) value.classList.add(change * better > 0 ? 'is-good' : 'is-bad');
			value.textContent = same ? pbT('stats.same') : pbT(change > 0 ? 'stats.more' : 'stats.less', { amount });
			const meta = document.createElement('div');
			meta.className = 'meta';
			meta.textContent = pbT('stats.against', { now: text(row[field]), before: text(before[field]) });
			item.append(label, value, meta);
			return item;
		}));
	}

	// Round steps for the axis: at most five lines, on 1, 2 or 5 times a power of ten
	function axisStep(span) {
		const power = 10 ** Math.floor(Math.log10(span / 4));
		return [1, 2, 5, 10].map((factor) => factor * power).find((step) => span / step <= 4);
	}

	function renderReadout(row) {
		const energy = unit === 'kwh';
		const titles = energy ? ['stats.usePerDay', 'stats.usePerMonth'] : ['stats.billPerDay', 'stats.billPerMonth'];
		byId('readoutTitle').textContent = row ? periodText(row) : pbT(titles[view === 'days' ? 0 : 1]);
		const month = data.months.find((item) => item.key === data.month);
		if (energy) {
			show('readoutValue', row ? kwh(row.load_kwh) : pbT('stats.average', { bill: kwh(average('load_kwh')) }), '');
		} else {
			show(
				'readoutValue',
				row ? kr(row.bill_kr) : pbT('stats.average', { bill: kr(average('bill_kr')) }),
				row ? billTone(row) : (view === 'days' ? monthTone(month) : ''),
			);
		}
		// What was used, also beside the bill: the day's or month's own, or the average of them
		let meta = '';
		if (row && energy) meta = pbT('stats.boughtSolarSold', { bought: kwh(row.import_kwh), solar: kwh(row.pv_kwh), sold: kwh(row.export_kwh) });
		else if (row) meta = pbT('stats.usedBoughtSold', { used: kwh(row.load_kwh), bought: kwh(row.import_kwh), sold: kwh(row.export_kwh) });
		else if (!energy) meta = pbT(view === 'days' ? 'stats.usedPerDay' : 'stats.usedPerMonth', { used: kwh(average('load_kwh')) });
		if (row && row.car_kwh > 0) meta += `, ${pbT('stats.carPart', { car: kwh(row.car_kwh) })}`;
		byId('readoutMeta').textContent = meta;
	}

	const rows = () => (view === 'days' ? data.days : data.months);
	const average = (field) => rows().reduce((sum, row) => sum + row[field], 0) / Math.max(1, rows().length);
	const amount = (row) => (unit === 'kwh' ? row.load_kwh : row.bill_kr);
	const amountText = (value) => (unit === 'kwh' ? kwh(value) : kr(value));

	// Where what the house used came from, from the foot of the bar. The car is a part of its own, whatever charged it.
	// What neither the meter nor the day's sun explains was in the battery from the day before
	function energyParts(row) {
		const car = Math.min(row.car_kwh || 0, row.load_kwh);
		const bought = Math.max(0, Math.min(row.import_kwh, row.load_kwh) - car);
		const rest = Math.max(0, row.load_kwh - car - bought);
		const sun = Math.min(rest, Math.max(0, row.pv_kwh - row.export_kwh));
		return { car, bought, battery: rest - sun, solar: sun };
	}

	function renderLegend() {
		const parts = rows().map((row) => ({ ...energyParts(row), sold: row.export_kwh }));
		const names = unit === 'kwh'
			? ['bought', 'solar', 'battery', 'car', 'sold'].filter((name) => parts.some((part) => part[name] >= 0.05))
			: [];
		byId('legend').hidden = rows().length < 2 && !names.length;
		byId('legend').replaceChildren(...[...names, ...(rows().length > 1 ? ['average'] : [])]
			.map((name) => {
				const item = document.createElement('span');
				item.className = `part-${name}`;
				item.textContent = pbT(`stats.legend.${name}`);
				return item;
			}));
	}

	// Every day of the month has its place, also the ones that have not been yet
	function slots() {
		if (view === 'months') return data.months.map((row) => [row.key, row]);
		const [year, month] = data.month.split('-').map(Number);
		const known = new Map(data.days.map((row) => [row.key, row]));
		return Array.from({ length: new Date(year, month, 0).getDate() }, (_, index) => {
			const key = `${data.month}-${String(index + 1).padStart(2, '0')}`;
			return [key, known.get(key)];
		});
	}

	function renderChart() {
		const bills = rows().map(amount);
		const highest = Math.max(0, ...bills);
		// What was sold left the house, so it stands under the line
		const lowest = Math.min(0, ...(unit === 'kwh' ? rows().map((row) => -row.export_kwh) : bills));
		const step = axisStep(Math.max(1, highest - lowest));
		const top = Math.max(step, Math.ceil(highest / step) * step);
		// A little under the line takes only the room it needs
		const bottom = lowest > -step / 2 ? lowest : Math.floor(lowest / step) * step;
		const percent = (value) => ((top - value) / (top - bottom)) * 100;

		const plot = document.createElement('div');
		plot.className = 'plot';
		for (let value = Math.ceil(bottom / step) * step; value <= top + step / 2; value += step) {
			const line = document.createElement('div');
			line.className = Math.abs(value) < step / 2 ? 'gridline zero' : 'gridline';
			line.style.top = `${percent(value)}%`;
			const label = document.createElement('span');
			label.textContent = number(value, step < 1 ? 1 : 0);
			line.appendChild(label);
			plot.appendChild(line);
		}

		const columns = document.createElement('div');
		columns.className = 'columns';
		const all = slots();
		const activate = (column, row) => {
			columns.querySelectorAll('.is-active').forEach((item) => item.classList.remove('is-active'));
			if (column) column.classList.add('is-active');
			renderReadout(row);
		};
		all.forEach(([key, row], index) => {
			const column = document.createElement(row ? 'button' : 'div');
			column.className = 'column';
			const label = document.createElement('span');
			if (view === 'months') {
				label.textContent = dateText(key, { month: 'short' }).replace('.', '');
			} else {
				label.textContent = index === 0 || (index + 1) % 5 === 0 ? String(index + 1) : '';
			}
			column.appendChild(label);
			if (row) {
				column.type = 'button';
				const value = amount(row);
				column.setAttribute('aria-label', `${periodText(row)}: ${amountText(value)}`);
				const bar = document.createElement('i');
				const from = percent(Math.max(0, value));
				bar.style.top = `${from}%`;
				bar.style.height = `${percent(Math.min(0, value)) - from}%`;
				if (value < 0) bar.className = 'earned';
				column.appendChild(bar);
				if (unit === 'kwh') {
					Object.entries(energyParts(row)).forEach(([name, part]) => {
						if (part <= 0) return;
						const piece = document.createElement('b');
						piece.className = `part-${name}`;
						piece.style.height = `${(part / value) * 100}%`;
						bar.appendChild(piece);
					});
					const sold = document.createElement('i');
					sold.className = 'earned';
					sold.style.top = `${percent(0)}%`;
					sold.style.height = `${percent(-row.export_kwh) - percent(0)}%`;
					column.appendChild(sold);
				}
				column.addEventListener('pointerenter', () => activate(column, row));
				column.addEventListener('focus', () => activate(column, row));
				column.addEventListener('click', () => {
					if (view === 'months') openMonth(row.key, 'days');
					else activate(column, row);
				});
				if (view === 'months') column.classList.add('can-open');
			}
			columns.appendChild(column);
		});
		columns.addEventListener('pointerleave', (event) => {
			// A finger leaves when it is lifted: the day it chose stays
			if (event.pointerType === 'mouse') activate(null, null);
		});
		plot.appendChild(columns);
		if (rows().length > 1) {
			// The average the heading says, across the bars
			const line = document.createElement('div');
			line.className = 'average-line';
			line.style.top = `${percent(average(unit === 'kwh' ? 'load_kwh' : 'bill_kr'))}%`;
			plot.appendChild(line);
		}
		chart.classList.toggle('is-energy', unit === 'kwh');
		chart.replaceChildren(plot);
		renderLegend();
		renderReadout(null);
	}

	function renderTable() {
		byId('batteryHead').hidden = !hasBattery();
		byId('carHead').hidden = !hasCar();
		byId('periodHead').textContent = pbT(view === 'days' ? 'stats.day' : 'stats.month');
		byId('rows').replaceChildren(...rows().slice().reverse().map((row) => {
			const line = document.createElement('tr');
			const name = document.createElement('th');
			name.scope = 'row';
			if (view === 'days') {
				// The month is above the table already; a phone shows the weekday and the day only
				const long = document.createElement('span');
				long.className = 'date-long';
				long.textContent = dateText(row.key, { weekday: 'short', day: 'numeric', month: 'short' });
				const short = document.createElement('span');
				short.className = 'date-short';
				short.textContent = dateText(row.key, { weekday: 'short', day: 'numeric' });
				name.append(long, short);
			} else {
				name.textContent = monthText(row.key);
			}
			line.appendChild(name);
			const tone = billTone(row);
			// The unit stands in each cell, and in the heading instead on a phone, where five columns must fit
			const energy = (value) => [number(value, value < 100 ? 1 : 0), 'kWh'];
			const car = row.car_kwh === null ? ['–', ''] : energy(row.car_kwh);
			[energy(row.load_kwh), ...(hasCar() ? [car] : []), ...(hasBattery() ? [[...energy(row.battery_kwh), '', 'wide-only']] : []), [...energy(row.import_kwh)], [...energy(row.export_kwh)], [number(row.bill_kr, 2), 'kr', tone]].forEach(([text, suffix, name, extra]) => {
				const cell = document.createElement('td');
				cell.textContent = text;
				const unitText = document.createElement('span');
				unitText.className = 'unit';
				unitText.textContent = suffix && `\u00a0${suffix}`;
				cell.appendChild(unitText);
				if (name) cell.className = `is-${name}`;
				if (extra) cell.classList.add(extra);
				line.appendChild(cell);
			});
			return line;
		}));
	}

	const neighbour = (offset) => data && data.months[data.months.findIndex((row) => row.key === shown) + offset];

	function showMonth(key) {
		shown = key;
		byId('monthName').textContent = monthText(key);
		byId('previousMonth').disabled = !neighbour(-1);
		byId('nextMonth').disabled = !neighbour(1);
		renderSummary(neighbour(0));
	}

	function render() {
		showMonth(data.month);
		toggles.forEach((button) => button.setAttribute('aria-pressed', String(button.dataset.view === view)));
		unitToggles.forEach((button) => button.setAttribute('aria-pressed', String(button.dataset.unit === unit)));
		message.hidden = true;
		content.hidden = false;
		renderChart();
		renderTable();
		fitChart();
	}

	// In a frame the chart takes the height the frame has left, so the cards fit without a scrollbar.
	// The open table may still scroll: the chart keeps the height it had before it was opened.
	function fitChart() {
		const frame = document.documentElement.clientHeight;
		if (mode !== 'embed' || content.hidden || !frame || document.querySelector('.numbers[open]')) return;
		chart.style.height = '';
		const natural = chart.offsetHeight;
		const page = getComputedStyle(content.parentElement);
		const used = content.getBoundingClientRect().bottom + window.scrollY + parseFloat(page.paddingBottom);
		const spare = frame - used;
		const height = Math.round(Math.min(360, Math.max(160, natural + spare)));
		if (height !== natural) chart.style.height = `${height}px`;
	}

	let fitting = 0;
	function fitSoon() {
		cancelAnimationFrame(fitting);
		fitting = requestAnimationFrame(fitChart);
	}

	async function openMonth(month, nextView) {
		const current = ++request;
		content.classList.add('is-loading');
		try {
			const url = `/powerbuddy/stats/data${month ? `?month=${encodeURIComponent(month)}` : ''}`;
			const res = await fetch(url, { cache: 'no-store' });
			if (current !== request) return;
			if (res.status === 401) {
				showMessage(pbT('stats.loginRequired'), true);
				return;
			}
			if (!res.ok) throw new Error(String(res.status));
			const answer = await res.json();
			if (current !== request) return;
			data = answer;
			view = nextView || view;
			// Before the first prices are fetched every bill would be 0 kr
			const priced = data.months.some((row) => row.average_price_kr !== null);
			if (data.month && priced) render();
			else showMessage(pbT(data.month ? 'stats.pricesMissing' : 'stats.empty'));
		} catch (_) {
			if (current !== request) return;
			if (data && data.month) showMonth(data.month);
			showMessage(pbT('stats.failed'));
		} finally {
			if (current === request) content.classList.remove('is-loading');
		}
	}

	function step(offset) {
		const row = neighbour(offset);
		if (!row) return;
		showMonth(row.key);
		openMonth(row.key);
	}

	if (embedded) {
		document.documentElement.classList.add('embed', 'embed-mode');
		if (mode === 'compact') document.documentElement.classList.add('compact', 'compact-mode');
	}
	byId('previousMonth').addEventListener('click', () => step(-1));
	byId('nextMonth').addEventListener('click', () => step(1));
	// Pulled down: the same month with fresh numbers
	window.pbRefresh = () => openMonth(data ? data.month : undefined);
	window.pbSwipe(byId('summary'), { allowed: (offset) => Boolean(neighbour(offset)), change: step });
	toggles.forEach((button) => button.addEventListener('click', () => {
		view = button.dataset.view;
		render();
	}));
	unitToggles.forEach((button) => button.addEventListener('click', () => {
		unit = button.dataset.unit;
		render();
	}));
	if (mode === 'embed') {
		window.addEventListener('resize', fitSoon);
		document.querySelector('.numbers').addEventListener('toggle', fitSoon);
		window.addEventListener('message', (event) => {
			if (event.data && event.data.type === 'powerbuddy-modal-opened') fitSoon();
		});
	}
	openMonth();
})();
