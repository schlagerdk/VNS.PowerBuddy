/* A card that follows a finger sideways: the statistics' top card.
   allowed(offset): whether there is something that way. 1 is a swipe to the left (onwards), -1 to the right (back).
   change(offset): shows it once the card has slid out. */
window.pbSwipe = function (element, { allowed, change }) {
	const edge = 24;
	const calm = window.matchMedia('(prefers-reduced-motion: reduce)');
	let start = null;
	let sideways = false;
	let moved = 0;
	let busy = false;

	const offsetOf = (distance) => (distance < 0 ? 1 : -1);

	function place(distance) {
		element.style.transform = distance ? `translateX(${distance}px)` : '';
		element.style.opacity = distance ? String(1 - Math.min(0.5, Math.abs(distance) / element.offsetWidth)) : '';
	}

	async function slide(from, to, fromOpacity, toOpacity) {
		if (calm.matches) return;
		await element.animate(
			[{ transform: `translateX(${from}px)`, opacity: fromOpacity }, { transform: `translateX(${to}px)`, opacity: toOpacity }],
			{ duration: 150, easing: 'ease-out' },
		).finished;
	}

	async function finish(distance, turn) {
		const opacity = Number(element.style.opacity || 1);
		busy = true;
		try {
			if (!turn) {
				place(0);
				await slide(distance, 0, opacity, 1);
				return;
			}
			const offset = offsetOf(distance);
			const away = element.offsetWidth * 0.6;
			await slide(distance, -offset * away, opacity, 0);
			change(offset);
			place(0);
			await slide(offset * away, 0, 0, 1);
		} finally {
			busy = false;
		}
	}

	function release(turn) {
		const distance = moved;
		const wasSideways = sideways;
		start = null;
		sideways = false;
		moved = 0;
		if (wasSideways) finish(distance, turn);
	}

	element.addEventListener('touchstart', (event) => {
		if (event.touches.length !== 1) {
			release(false);
			return;
		}
		const touch = event.touches[0];
		// The screen's edges are the browser's own back and forward
		if (busy || touch.clientX < edge || touch.clientX > window.innerWidth - edge) return;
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
		place(allowed(offsetOf(x)) ? x : x * 0.2);
	}, { passive: false });

	element.addEventListener('touchend', (event) => {
		if (!start || !sideways) {
			start = null;
			return;
		}
		const length = Math.abs(moved);
		const fast = length > 30 && length / Math.max(1, event.timeStamp - start.time) > 0.4;
		const possible = allowed(offsetOf(moved));
		if (!possible) moved *= 0.2;
		release(possible && (fast || length > Math.min(90, element.offsetWidth / 4)));
	}, { passive: true });

	element.addEventListener('touchcancel', () => release(false), { passive: true });
};
