const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const source = fs.readFileSync(
	path.join(__dirname, '../src/powerbuddy/static/scripts/powerbuddy.js'), 'utf8'
);
const menuMarker = source.indexOf("const menuButton = document.getElementById('pbHeaderMenuButton');");
const start = source.lastIndexOf('(function () {', menuMarker);
const end = source.indexOf('\n\t\t})();', menuMarker);
assert.ok(menuMarker >= 0 && start >= 0 && end > start, 'dashboard menu handler not found');
const script = new vm.Script(source.slice(start, end + '\n\t\t})();'.length));

class Element {
	constructor(attributes = {}, parent = null) {
		this.attributes = attributes;
		this.parent = parent;
		this.listeners = {};
		const styles = new Map();
		this.style = {
			setProperty: (name, value) => styles.set(name, value),
			removeProperty: (name) => styles.delete(name),
			getPropertyValue: (name) => styles.get(name) || '',
		};
		const classes = new Set();
		this.classList = {
			add: (...names) => names.forEach((name) => classes.add(name)),
			remove: (...names) => names.forEach((name) => classes.delete(name)),
			contains: (name) => classes.has(name),
			toggle: (name, force = !classes.has(name)) => {
				if (force) classes.add(name);
				else classes.delete(name);
				return force;
			},
		};
	}

	addEventListener(type, listener) {
		(this.listeners[type] ||= []).push(listener);
	}

	setAttribute(name, value) {
		this.attributes[name] = String(value);
	}

	getAttribute(name) {
		return this.attributes[name] ?? null;
	}

	contains(node) {
		for (let current = node; current; current = current.parent) {
			if (current === this) return true;
		}
		return false;
	}

	focus() {
		this.focused = true;
	}

	click(target = this) {
		for (const listener of this.listeners.click || []) listener({ target });
	}
}

function dashboard() {
	const logs = new Element();
	const settings = new Element();
	const login = new Element();
	const logClose = new Element();
	const settingsClose = new Element();
	const loginClose = new Element();
	const menuButton = new Element();
	const menuPanel = new Element();
	const logMenu = new Element({ 'data-menu-action': 'logs' }, menuPanel);
	const settingsMenu = new Element({ 'data-menu-action': 'settings' }, menuPanel);
	const page = new Element();
	const documentListeners = {};
	const elements = {
		pbHeaderMenuButton: menuButton,
		pbMenuPanel: menuPanel,
		pbLogModal: logs,
		pbLogModalClose: logClose,
		pbSettingsModal: settings,
		pbSettingsModalClose: settingsClose,
		pbHeaderLoginModal: login,
		pbHeaderLoginClose: loginClose,
	};
	const document = {
		body: new Element(),
		getElementById: (id) => elements[id] || null,
		querySelectorAll: (selector) => selector === '[data-menu-action]' ? [logMenu, settingsMenu] : [],
		querySelector: () => [logs, settings, login].find((item) => item.classList.contains('open')) || null,
		addEventListener: (type, listener) => {
			(documentListeners[type] ||= []).push(listener);
		},
		dispatch: (type, event) => {
			for (const listener of documentListeners[type] || []) listener(event);
		},
	};
	const window = {
		PB_LANG: 'da',
		PB_I18N: {},
		location: { href: 'https://test.invalid/powerbuddy', search: '' },
		scrollY: 0,
		scrollTo: (x, y) => { window.scrollY = y; },
		setTimeout: () => 0,
		clearTimeout: () => {},
		addEventListener: () => {},
		matchMedia: () => ({ matches: false }),
	};
	const fetch = async () => ({ ok: true, json: async () => ({ ok: true, authorized: true, lines: [] }) });
	script.runInNewContext({
		document, window, fetch, URL, URLSearchParams,
		pbT: (key) => key,
		pbBase: '/powerbuddy',
	});
	return { logs, settings, login, logClose, settingsClose, logMenu, settingsMenu, menuButton, menuPanel, page, document, window };
}

const css = fs.readFileSync(
	path.join(__dirname, '../src/powerbuddy/static/css/powerbuddy.css'), 'utf8'
);

test('an action dialog taller than the screen scrolls inside its card', () => {
	const rule = (name) => css.match(new RegExp(`\\n\\t\\t\\.${name} \\{([^}]*)\\}`))[1];
	assert.match(rule('pb-action-modal-card'), /max-height: 100%/);
	assert.match(rule('pb-action-modal-card'), /flex-direction: column/);
	assert.match(rule('pb-action-modal-body'), /overflow-y: auto/);
	assert.match(rule('pb-action-modal-body'), /min-height: 0/);
});

test('a touch inside an open action dialog does not pull to refresh', () => {
	const pull = fs.readFileSync(path.join(__dirname, '../src/powerbuddy/static/scripts/pull.js'), 'utf8');
	const from = pull.indexOf('function isInteractionInsideModal(');
	const inside = pull.slice(from, pull.indexOf('function setIndicatorState(', from));
	assert.match(inside, /closest\('[^']*\.pb-action-modal\.open/);
});

async function openMenu(ui) {
	await new Promise((resolve) => setImmediate(resolve));
	ui.menuButton.click();
	assert.equal(ui.menuPanel.classList.contains('open'), true);
}

test('the menu closes on a press outside it and with Escape, not on a press inside it', async () => {
	const ui = dashboard();
	await openMenu(ui);
	ui.document.dispatch('pointerdown', { target: ui.logMenu });
	assert.equal(ui.menuPanel.classList.contains('open'), true);
	ui.document.dispatch('pointerdown', { target: ui.menuButton });
	assert.equal(ui.menuPanel.classList.contains('open'), true);
	ui.document.dispatch('pointerdown', { target: ui.page });
	assert.equal(ui.menuPanel.classList.contains('open'), false);
	assert.equal(ui.menuButton.getAttribute('aria-expanded'), 'false');

	await openMenu(ui);
	ui.document.dispatch('keydown', { key: 'Escape' });
	assert.equal(ui.menuPanel.classList.contains('open'), false);
	assert.equal(ui.menuButton.focused, true);
});

test('log and settings stay open on backdrop clicks and close with their X', () => {
	const ui = dashboard();
	for (const [modal, menu, close] of [
		[ui.logs, ui.logMenu, ui.logClose],
		[ui.settings, ui.settingsMenu, ui.settingsClose],
	]) {
		menu.click();
		assert.equal(modal.classList.contains('open'), true);
		assert.equal(modal.getAttribute('aria-hidden'), 'false');
		assert.equal(ui.document.body.classList.contains('pb-modal-open'), true);
		modal.click();
		assert.equal(modal.classList.contains('open'), true);
		assert.equal(modal.getAttribute('aria-hidden'), 'false');
		close.click();
		assert.equal(modal.classList.contains('open'), false);
		assert.equal(modal.getAttribute('aria-hidden'), 'true');
		assert.equal(ui.document.body.classList.contains('pb-modal-open'), false);
	}
});

test('the login modal still closes when its backdrop is clicked', () => {
	const ui = dashboard();
	ui.login.classList.add('open');
	ui.login.setAttribute('aria-hidden', 'false');
	ui.login.click();
	assert.equal(ui.login.classList.contains('open'), false);
	assert.equal(ui.login.getAttribute('aria-hidden'), 'true');
});

test('settings lock and restore the page position, even if opened again', () => {
	const ui = dashboard();
	ui.window.scrollY = 240;
	ui.settingsMenu.click();
	assert.equal(ui.document.body.classList.contains('pb-settings-scroll-lock'), true);
	assert.equal(ui.document.body.style.getPropertyValue('--pb-settings-page-offset'), '-240px');

	ui.window.scrollY = 0;
	ui.settingsMenu.click();
	assert.equal(ui.document.body.style.getPropertyValue('--pb-settings-page-offset'), '-240px');
	ui.settings.click();
	assert.equal(ui.document.body.classList.contains('pb-settings-scroll-lock'), true);

	ui.settingsClose.click();
	assert.equal(ui.window.scrollY, 240);
	assert.equal(ui.document.body.classList.contains('pb-settings-scroll-lock'), false);
	assert.equal(ui.document.body.classList.contains('pb-modal-open'), false);
	assert.equal(ui.document.body.style.getPropertyValue('--pb-settings-page-offset'), '');
});

test('closing settings leaves the general lock in place while another modal is open', () => {
	const ui = dashboard();
	ui.window.scrollY = 120;
	ui.settingsMenu.click();
	ui.logs.classList.add('open');

	ui.settingsClose.click();
	assert.equal(ui.window.scrollY, 120);
	assert.equal(ui.document.body.classList.contains('pb-settings-scroll-lock'), false);
	assert.equal(ui.document.body.classList.contains('pb-modal-open'), true);

	ui.logClose.click();
	assert.equal(ui.document.body.classList.contains('pb-modal-open'), false);
});

test('Escape closes the open log, settings or login dialog, but not one under another dialog', () => {
	const ui = dashboard();
	for (const [modal, open] of [
		[ui.logs, () => ui.logMenu.click()],
		[ui.settings, () => ui.settingsMenu.click()],
		[ui.login, () => ui.login.classList.add('open')],
	]) {
		open();
		ui.document.dispatch('keydown', { key: 'Enter' });
		assert.equal(modal.classList.contains('open'), true);
		ui.document.dispatch('keydown', { key: 'Escape' });
		assert.equal(modal.classList.contains('open'), false);
	}

	ui.settingsMenu.click();
	const confirm = { classList: { contains: () => true } };
	const all = ui.document.querySelectorAll;
	ui.document.querySelectorAll = (selector) => selector === '.pb-action-modal.open' ? [confirm] : all(selector);
	ui.document.dispatch('keydown', { key: 'Escape' });
	assert.equal(ui.settings.classList.contains('open'), true);
});

test('a press on an hour gives the password field the focus before the server answers', async () => {
	const from = source.indexOf('async function refreshAuthPanel(');
	const body = source.slice(from, source.indexOf('function openModal(', from));
	const run = (lastAuthorized) => {
		const context = {
			lastAuthorized,
			shown: 0,
			setStatus: () => {},
			pbT: (key) => key,
			showEditorPanel: () => {},
			requestAuthStatus: () => new Promise(() => {}),
		};
		context.showLoginPanel = () => { context.shown += 1; };
		vm.runInNewContext(`${body}\nrefreshAuthPanel();`, context);
		return context.shown;
	};
	assert.equal(run(false), 1);
	assert.equal(run(true), 0);
	assert.equal(run(null), 0);
});
