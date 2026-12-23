/* A swipe sideways on the statistics' top card: it changes the month as the arrows do, the card stays where it is.
   allowed(offset): whether there is something that way. 1 is a swipe to the left (onwards), -1 to the right (back).
   change(offset): shows it. */
window.pbSwipe = function (element, { allowed, change }) {
	const edge = 24;
	let start = null;
	let sideways = false;
	let moved = 0;

	const offsetOf = (distance) => (distance < 0 ? 1 : -1);

	function reset() {
		start = null;
		sideways = false;
		moved = 0;
	}

	element.addEventListener('touchstart', (event) => {
		if (event.touches.length !== 1) {
			reset();
			return;
		}
		const touch = event.touches[0];
		// The screen's edges are the browser's own back and forward
		if (touch.clientX < edge || touch.clientX > window.innerWidth - edge) return;
		start = { x: touch.clientX, y: touch.clientY, time: event.timeStamp };
	}, { passive: true });

	element.addEventListener('touchmove', (event) => {
		if (!start) return;
		const x = event.touches[0].clientX - start.x;
		const y = event.touches[0].clientY - start.y;
		if (!sideways) {
			if (Math.max(Math.abs(x), Math.abs(y)) < 8) return;
			// Up or down: the page scrolls, or is pulled to refresh
			if (Math.abs(x) <= Math.abs(y)) {
				start = null;
				return;
			}
			sideways = true;
		}
		if (event.cancelable) event.preventDefault();
		moved = x;
	}, { passive: false });

	element.addEventListener('touchend', (event) => {
		if (!start || !sideways) {
			reset();
			return;
		}
		const length = Math.abs(moved);
		const fast = length > 30 && length / Math.max(1, event.timeStamp - start.time) > 0.4;
		const offset = offsetOf(moved);
		const turn = allowed(offset) && (fast || length > Math.min(90, element.offsetWidth / 4));
		reset();
		if (turn) change(offset);
	}, { passive: true });

	element.addEventListener('touchcancel', reset, { passive: true });
};
