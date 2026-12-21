/* Pull down to refresh, on the dashboard and the statistics. A page with its own way to refresh gives it as
   window.pbRefresh, which returns a promise; the others are loaded again. */
(function () {
	if (!('ontouchstart' in window) || !window.matchMedia('(pointer: coarse)').matches) {
		return;
	}

	const pullThresholdPx = 90;
	const indicatorMaxTravelPx = 72;
	const indicator = document.getElementById('pullRefreshIndicator');
	const indicatorText = document.getElementById('pullRefreshText');
	const pbT = (key) => (window.PB_I18N || {})[key] || key;
	let isPullingFromTop = false;
	let pullRefreshBlocked = false;
	let startX = 0;
	let startY = 0;
	let maxPull = 0;

	function isWithinHorizontallyScrollableChart(target) {
		if (!(target instanceof Element)) {
			return false;
		}

		const scrollEl = target.closest('.chart-scroll');
		if (!scrollEl) {
			return false;
		}

		return scrollEl.scrollWidth > (scrollEl.clientWidth + 1);
	}

	function isInteractionInsideModal(target) {
		if (!(target instanceof Element)) {
			return false;
		}

		if (target.closest('.pb-log-modal.open, .pb-action-modal.open, .pb-menu-panel.open')) {
			return true;
		}

		const openModal = document.querySelector('.pb-log-modal.open');
		const openMenu = document.querySelector('.pb-menu-panel.open');
		if (!openModal && !openMenu) {
			return false;
		}

		return !!target.closest('.pb-log-modal, .pb-menu-panel');
	}

	function setIndicatorState(pullPx) {
		if (!indicator || !indicatorText) {
			return;
		}

		if (pullPx <= 0) {
			indicator.classList.remove('visible', 'ready');
			indicator.style.transform = 'translate(-50%, -140%)';
			indicatorText.textContent = pbT('pull.pull');
			return;
		}

		const travel = Math.min(indicatorMaxTravelPx, pullPx * 0.58);
		const isReady = pullPx >= pullThresholdPx;
		indicator.classList.add('visible');
		indicator.classList.toggle('ready', isReady);
		indicator.style.transform = `translate(-50%, calc(-140% + ${travel}px))`;
		indicatorText.textContent = pbT(isReady ? 'pull.release' : 'pull.pull');
	}

	window.addEventListener('touchstart', (event) => {
		pullRefreshBlocked = isInteractionInsideModal(event.target);
		if (pullRefreshBlocked) {
			isPullingFromTop = false;
			setIndicatorState(0);
			return;
		}

		if (event.touches.length === 1 && isWithinHorizontallyScrollableChart(event.target)) {
			isPullingFromTop = false;
			setIndicatorState(0);
			return;
		}

		if (event.touches.length !== 1 || window.scrollY > 0) {
			isPullingFromTop = false;
			setIndicatorState(0);
			return;
		}

		isPullingFromTop = true;
		startX = event.touches[0].clientX;
		startY = event.touches[0].clientY;
		maxPull = 0;
		setIndicatorState(0);
	}, { passive: true });

	window.addEventListener('touchmove', (event) => {
		if (pullRefreshBlocked || isInteractionInsideModal(event.target)) {
			isPullingFromTop = false;
			setIndicatorState(0);
			return;
		}

		if (!isPullingFromTop || event.touches.length !== 1) {
			return;
		}

		const deltaY = event.touches[0].clientY - startY;
		// Up, or a swipe sideways
		if (deltaY <= Math.abs(event.touches[0].clientX - startX)) {
			isPullingFromTop = false;
			setIndicatorState(0);
			return;
		}

		if (deltaY > maxPull) {
			maxPull = deltaY;
		}

		setIndicatorState(deltaY);
	}, { passive: true });

	window.addEventListener('touchend', () => {
		if (isPullingFromTop && maxPull >= pullThresholdPx) {
			if (indicatorText) {
				indicatorText.textContent = pbT('pull.refreshing');
			}
			isPullingFromTop = false;
			window.setTimeout(async () => {
				if (!window.pbRefresh) {
					window.location.reload();
					return;
				}
				await window.pbRefresh();
				setIndicatorState(0);
			}, 120);
			return;
		}

		setIndicatorState(0);
		isPullingFromTop = false;
		pullRefreshBlocked = false;
		startY = 0;
		maxPull = 0;
	}, { passive: true });

	window.addEventListener('touchcancel', () => {
		setIndicatorState(0);
		isPullingFromTop = false;
		pullRefreshBlocked = false;
		startY = 0;
		maxPull = 0;
	}, { passive: true });
})();
