const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, '../src/powerbuddy/static/scripts/swipe.js'), 'utf8');

// Swipes a card through the points, 100 ms apart, and returns the changes it asked for
async function swipe(points, allowed = () => true) {
	const listeners = {};
	const styles = [];
	// The card itself never moves: only the numbers on it change, as with the arrows
	const element = {
		offsetWidth: 360,
		style: new Proxy({}, { set: (target, key, value) => { styles.push(key); target[key] = value; return true; } }),
		addEventListener: (type, listener) => { listeners[type] = listener; },
		animate: () => { styles.push('animate'); return { finished: Promise.resolve() }; },
	};
	const window = { innerWidth: 390, matchMedia: () => ({ matches: false }) };
	vm.runInNewContext(source, { window });
	const changes = [];
	window.pbSwipe(element, { allowed, change: (offset) => { changes.push(offset); } });
	const event = ([clientX, clientY], index) => ({
		touches: [{ clientX, clientY }], timeStamp: index * 100, cancelable: true, preventDefault: () => {},
	});
	points.forEach((point, index) => listeners[index ? 'touchmove' : 'touchstart'](event(point, index)));
	listeners.touchend({ touches: [], timeStamp: points.length * 100 });
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(styles, []);
	return changes;
}

test('a swipe to the left goes onwards and one to the right goes back', async () => {
	assert.deepEqual(await swipe([[300, 200], [240, 205], [150, 210]]), [1]);
	assert.deepEqual(await swipe([[100, 200], [160, 205], [250, 210]]), [-1]);
});

test('a scroll, a tap, a short slow drag and the edge of the screen change nothing', async () => {
	assert.deepEqual(await swipe([[300, 200], [290, 260], [150, 400]]), []);
	assert.deepEqual(await swipe([[300, 200]]), []);
	assert.deepEqual(await swipe([[300, 200], [280, 200], [260, 200]]), []);
	assert.deepEqual(await swipe([[10, 200], [100, 200], [250, 200]]), []);
});

test('nothing changes where there is no more to show', async () => {
	assert.deepEqual(await swipe([[300, 200], [240, 200], [150, 200]], (offset) => offset === -1), []);
});
