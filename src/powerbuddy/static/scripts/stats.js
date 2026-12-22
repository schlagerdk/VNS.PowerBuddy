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

	function renderSummary(row) {
		show('bill', kr(row.bill_kr), monthTone(row));
		byId('billMeta').textContent = pbT('stats.afterSale', { net: kr(row.net_kr) });
		byId('withoutMeta').textContent = pbT('stats.without', { without: kr(row.without_kr) });
		show('bought', kwh(row.import_kwh), monthTone(row));
		byId('boughtMeta').textContent = row.paid_price_kr === null || row.average_price_kr === null
			? ''
			: pbT('stats.boughtMeta', { paid: number(row.paid_price_kr, 2), average: number(row.average_price_kr, 2) });
		byId('sold').textContent = kwh(row.export_kwh);
		byId('soldMeta').textContent = pbT('stats.soldMeta', { earned: kr(row.earned_kr) });
		byId('solar').textContent = kwh(row.pv_kwh);
		show('saved', kr(row.saved_kr), savedTone(row.saved_kr));
		// The battery's part is the rest, so that the two rounded amounts add up to the one above them
		const solar = Math.round(row.solar_saved_kr);
		const battery = Math.round(row.saved_kr) - solar;
		byId('savedMeta').textContent = pbT('stats.savedMeta', { solar: number(solar, 0), battery: number(battery, 0) });
		byId('note').textContent = `${pbT('stats.note')} ${pbT('stats.colors')}`
			+ (row.unpriced_hours ? ` ${pbT('stats.unpriced', { hours: row.unpriced_hours })}` : '');
		byId('note').classList.toggle('is-needed', row.unpriced_hours > 0);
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
		if (row) meta = pbT('stats.usedBoughtSold', { used: kwh(row.load_kwh), bought: kwh(row.import_kwh), sold: kwh(row.export_kwh) });
		else if (!energy) meta = pbT(view === 'days' ? 'stats.usedPerDay' : 'stats.usedPerMonth', { used: kwh(average('load_kwh')) });
		byId('readoutMeta').textContent = meta;
	}

	const rows = () => (view === 'days' ? data.days : data.months);
	const average = (field) => rows().reduce((sum, row) => sum + row[field], 0) / Math.max(1, rows().length);
	const amount = (row) => (unit === 'kwh' ? row.load_kwh : row.bill_kr);
	const amountText = (value) => (unit === 'kwh' ? kwh(value) : kr(value));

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
		const lowest = Math.min(0, ...bills);
		const step = axisStep(Math.max(1, highest - lowest));
		const top = Math.max(step, Math.ceil(highest / step) * step);
		const bottom = Math.floor(lowest / step) * step;
		const percent = (value) => ((top - value) / (top - bottom)) * 100;

		const plot = document.createElement('div');
		plot.className = 'plot';
		for (let value = bottom; value <= top + step / 2; value += step) {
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
		chart.classList.toggle('is-energy', unit === 'kwh');
		chart.replaceChildren(plot);
		renderReadout(null);
	}

	function renderTable() {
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
			[[...energy(row.load_kwh)], [...energy(row.import_kwh)], [...energy(row.export_kwh)], [number(row.bill_kr, 2), 'kr', tone]].forEach(([text, suffix, name]) => {
				const cell = document.createElement('td');
				cell.textContent = text;
				const unitText = document.createElement('span');
				unitText.className = 'unit';
				unitText.textContent = `\u00a0${suffix}`;
				cell.appendChild(unitText);
				if (name) cell.className = `is-${name}`;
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
