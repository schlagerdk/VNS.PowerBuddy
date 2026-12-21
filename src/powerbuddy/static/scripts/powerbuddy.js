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

		function pbDecimal(value) {
			return String(value).replace('.', pbT('format.decimal'));
		}

		(function () {
			// Stretch each flag's dashed line from the flag down to the top of its bar.
			const wrappers = Array.from(document.querySelectorAll('.bar-wrapper')).filter((w) => w.querySelector('.bar-flag-line'));
			if (!wrappers.length) return;
			const update = () => {
				wrappers.forEach((wrapper) => {
					const bar = wrapper.querySelector('.bar');
					const line = wrapper.querySelector('.bar-flag-line');
					if (!bar || !line || !bar.offsetParent) return;
					line.style.height = `${Math.max(0, bar.offsetTop + 50)}px`;
				});
			};
			update();
			window.addEventListener('resize', update);
			if (window.ResizeObserver) {
				const observer = new ResizeObserver(update);
				wrappers.forEach((wrapper) => observer.observe(wrapper));
			}
		})();

		(function () {
			const ua = navigator.userAgent || '';
			if (ua.indexOf('Electron') >= 0) {
				document.body.classList.add('electron-performance');
			}
		})();

		(function () {
			const legend = document.getElementById('pbChartLegendPlanned');
			if (legend) legend.hidden = !document.querySelector('.bar-wrapper.is-manual-action');
		})();

		(function () {
			const chart = document.getElementById("priceChart");
			if (!chart) return;

			const rangeToggle = chart.querySelector(".range-toggle");
			const chartScroll = chart.querySelector(".chart-scroll");
			const chartBars = chart.querySelector(".chart-bars");
			const buttons = Array.from(chart.querySelectorAll(".range-btn"));
			const bars = Array.from(chart.querySelectorAll(".bar-wrapper"));
			const chartDataArea = document.getElementById("pbChartDataArea");
			const isOverviewMode = chart.getAttribute("data-overview-mode") === "1";
			const availableBars = bars.length;
			const rangeStorageKey = isOverviewMode ? 'pb-chart-range-hours-overview' : 'pb-chart-range-hours';
			const scrollStorageKey = isOverviewMode ? 'pb-chart-scroll-overview' : 'pb-chart-scroll';
			const scrollHourMarkerKey = isOverviewMode ? 'pb-chart-scroll-hour-overview' : 'pb-chart-scroll-hour';
			const shortRange = 12;
			const longRange = availableBars;
			const forceLongRange = !isOverviewMode;
			if (isOverviewMode) {
				chart.classList.add("overview-mode");
			}

			function loadSavedRange() {
				try {
					const raw = window.localStorage.getItem(rangeStorageKey);
					if (!raw) return null;
					const parsed = Number(raw);
					return Number.isFinite(parsed) ? parsed : null;
				} catch (_) {
					return null;
				}
			}

			function saveRange(range) {
				try {
					window.localStorage.setItem(rangeStorageKey, String(range));
				} catch (_) {
					// Ignore storage errors (private mode, quota, etc.)
				}
			}

			function loadSavedScrollLeft() {
				try {
					const raw = window.sessionStorage.getItem(scrollStorageKey);
					if (!raw) return null;
					const parsed = Number(raw);
					return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
				} catch (_) {
					return null;
				}
			}

			function saveScrollLeft(scrollLeft) {
				try {
					window.sessionStorage.setItem(scrollStorageKey, String(Math.max(0, scrollLeft || 0)));
					window.sessionStorage.setItem(scrollHourMarkerKey, getCurrentHourMarker());
				} catch (_) {
					// Ignore storage errors (private mode, quota, etc.)
				}
			}

			function loadSavedHourMarker() {
				try {
					return window.sessionStorage.getItem(scrollHourMarkerKey) || null;
				} catch (_) {
					return null;
				}
			}

			function getCurrentHourMarker() {
				const serverMarker = (chart.getAttribute("data-current-start-time") || "").trim();
				if (serverMarker) {
					return serverMarker;
				}

				const now = new Date();
				const yyyy = String(now.getFullYear());
				const mm = String(now.getMonth() + 1).padStart(2, "0");
				const dd = String(now.getDate()).padStart(2, "0");
				const hh = String(now.getHours()).padStart(2, "0");
				return `${yyyy}-${mm}-${dd}T${hh}.00.00`;
			}

			function scrollToCurrentHourBar() {
				if (!chartScroll || !bars.length) return false;

				const currentMarker = getCurrentHourMarker();
				const currentBar = bars.find((bar) => (bar.getAttribute("data-start-time") || "") === currentMarker);
				if (!currentBar) return false;

				const targetLeft = Math.max(0, currentBar.offsetLeft - 16);
				const applyTargetScroll = () => {
					chartScroll.scrollLeft = targetLeft;
				};

				window.requestAnimationFrame(applyTargetScroll);
				window.setTimeout(applyTargetScroll, 80);
				window.setTimeout(applyTargetScroll, 220);
				saveScrollLeft(targetLeft);
				return true;
			}

			function restoreChartScrollLeft() {
				if (!chartScroll) return;
				const shouldPreferSavedScroll = new URLSearchParams(window.location.search).has("pbRefresh");
				if (!shouldPreferSavedScroll) {
					scrollToCurrentHourBar();
					return;
				}

				const currentHourMarker = getCurrentHourMarker();
				const savedHourMarker = loadSavedHourMarker();
				if (savedHourMarker !== currentHourMarker) {
					scrollToCurrentHourBar();
					return;
				}

				const savedScrollLeft = loadSavedScrollLeft();
				if (savedScrollLeft == null) {
					scrollToCurrentHourBar();
					return;
				}

				const applySavedScroll = () => {
					chartScroll.scrollLeft = savedScrollLeft;
				};

				window.requestAnimationFrame(applySavedScroll);
				window.setTimeout(applySavedScroll, 80);
				window.setTimeout(applySavedScroll, 220);
			}

			if (buttons[0]) {
				const hoursSuffix = pbT('chart.hoursSuffix');
				const shortLabel = availableBars <= shortRange ? `${availableBars}${hoursSuffix}` : `${shortRange}${hoursSuffix}`;
				buttons[0].textContent = shortLabel;
				buttons[0].setAttribute("data-range", String(Math.min(shortRange, availableBars)));
			}

			if (buttons[1]) {
				buttons[1].textContent = pbT('chart.rangeLong');
				buttons[1].setAttribute("data-range", String(longRange));
			}

			const mobileViewportQuery = window.matchMedia("(max-width: 900px)");
			const compactDesktopViewportQuery = window.matchMedia("(min-width: 901px) and (max-width: 1366px) and (orientation: landscape)");

			function isMobileForcedLongRange() {
				return forceLongRange;
			}

			function refreshRangeToggleVisibility() {
				if (!rangeToggle) return;
				const shouldHide = true;
				rangeToggle.style.display = shouldHide ? "none" : "inline-flex";
			}

			function fitChartHeightToViewport() {
				if (!chartBars || !chartDataArea) return;

				const isMobileViewport = mobileViewportQuery.matches;
				const isCompactDesktopViewport = compactDesktopViewportQuery.matches;
				// A low frame on another page: the chart fills what is left of the frame, also a tall one
				const isCompactFrame = document.documentElement.classList.contains('compact-mode');

				const viewportHeight = window.visualViewport ? window.visualViewport.height : window.innerHeight;
				const viewportBottom = viewportHeight;
				const chartRect = chart.getBoundingClientRect();
				const barsRect = chartBars.getBoundingClientRect();
				const chartStyles = window.getComputedStyle(chart);
				const chartMarginBottom = Number.parseFloat(chartStyles.marginBottom || '0') || 0;
				const pageEl = chart.closest('.page');
				const pagePaddingBottom = pageEl ? (Number.parseFloat(window.getComputedStyle(pageEl).paddingBottom || '0') || 0) : 0;
				const structuralBottomSpace = (isMobileViewport || isOverviewMode) ? 0 : (chartMarginBottom + pagePaddingBottom);
				const bottomGap = isCompactFrame ? 8 : (isOverviewMode ? 20 : (isMobileViewport ? 42 : 20)) + structuralBottomSpace;
				const chartOverhead = Math.max(0, chartRect.height - barsRect.height);
				const availableHeight = viewportBottom - chartRect.top - bottomGap - chartOverhead;
				const minHeight = isCompactFrame ? 200 : isOverviewMode ? 140 : (isMobileViewport ? 96 : (isCompactDesktopViewport ? 264 : 292));
				const maxHeight = isCompactFrame ? Infinity : isOverviewMode ? 492 : (isMobileViewport ? 320 : (isCompactDesktopViewport ? 464 : 492));
				const clampedHeight = Math.min(maxHeight, Math.max(minHeight, Math.floor(availableHeight)));

				chart.style.setProperty("--pb-chart-height", `${clampedHeight}px`);
				chart.style.setProperty("--pb-mobile-chart-height", `${clampedHeight}px`);
				if (isOverviewMode) {
					chartBars.style.height = `${clampedHeight}px`;
				}

				// Correct tiny residual overflow (often 1-10px) caused by mobile viewport rounding.
				const fittedRect = chart.getBoundingClientRect();
				const overflowPx = Math.ceil(fittedRect.bottom - (viewportBottom - 8));
				if (overflowPx > 0) {
					const adjustedHeight = Math.max(minHeight, clampedHeight - overflowPx - 2);
					chart.style.setProperty("--pb-chart-height", `${adjustedHeight}px`);
					chart.style.setProperty("--pb-mobile-chart-height", `${adjustedHeight}px`);
					if (isOverviewMode) {
						chartBars.style.height = `${adjustedHeight}px`;
					}
				}
			}

			let mobileFitFrame = 0;
			function scheduleViewportFit() {
				if (mobileFitFrame) {
					window.cancelAnimationFrame(mobileFitFrame);
				}

				mobileFitFrame = window.requestAnimationFrame(() => {
					mobileFitFrame = 0;
					fitChartHeightToViewport();
				});
			}

			function updateCounts(range) {
				chart.classList.add("compact-top");
			}

			function applyRange(range, persistSelection) {
				const normalizedRange = (isOverviewMode || isMobileForcedLongRange())
					? longRange
					: Math.max(1, Math.min(range, availableBars));
				chart.classList.toggle("show-12", !isOverviewMode && normalizedRange <= shortRange);
				chart.classList.toggle("show-24", isOverviewMode || normalizedRange > shortRange);

				const visibleCount = normalizedRange;
				if (chartBars) {
					chartBars.style.setProperty("--bar-cols", String(visibleCount));
				}

				bars.forEach((bar, index) => {
					bar.classList.toggle("is-hidden", index >= visibleCount);
					bar.classList.remove("edge-left", "edge-right");
					bar.querySelectorAll(".bar-flag").forEach((flag) => {
						flag.classList.remove("first", "last");
					});
				});

				const shouldApplyEdgeClasses = !mobileViewportQuery.matches && visibleCount > 17;
				if (shouldApplyEdgeClasses) {
					const visibleBars = bars.filter((_, index) => index < visibleCount);
					visibleBars.forEach((bar, index) => {
						if (index === 0) {
							bar.classList.add("edge-left");
							bar.querySelectorAll(".bar-flag").forEach((flag) => {
								flag.classList.add("first");
							});
						}
						if (index === visibleBars.length - 1) {
							bar.classList.add("edge-right");
							bar.querySelectorAll(".bar-flag").forEach((flag) => {
								flag.classList.add("last");
							});
						}
					});
				}

				buttons.forEach((btn) => {
					const value = Number(btn.getAttribute("data-range"));
					btn.classList.toggle("active", value === normalizedRange);
				});

				updateCounts(normalizedRange);
				scheduleViewportFit();
				if (persistSelection && !isOverviewMode && !isMobileForcedLongRange()) {
					saveRange(normalizedRange);
				}
			}

			function syncRangeModeWithViewport() {
				refreshRangeToggleVisibility();
				if (isOverviewMode) {
					applyRange(longRange, false);
					return;
				}

				if (isMobileForcedLongRange()) {
					applyRange(longRange, false);
					return;
				}

				const fallbackRange = availableBars <= shortRange ? availableBars : shortRange;
				const saved = loadSavedRange();
				const desktopRange = saved == null ? fallbackRange : Math.max(1, Math.min(saved, availableBars));
				applyRange(desktopRange, false);
			}

			if (!isOverviewMode && !forceLongRange) {
				buttons.forEach((btn) => {
					btn.addEventListener("click", () => {
						const range = Number(btn.getAttribute("data-range"));
						applyRange(range, true);
					});
				});
			}

			refreshRangeToggleVisibility();

			const defaultRange = (isOverviewMode || forceLongRange)
				? longRange
				: (availableBars <= shortRange ? availableBars : shortRange);
			const savedRange = isOverviewMode ? null : loadSavedRange();
			const initialRange = savedRange == null ? defaultRange : Math.max(1, Math.min(savedRange, availableBars));
			applyRange(initialRange, false);
			restoreChartScrollLeft();

			if (chartScroll) {
				let scrollSaveFrame = 0;
				chartScroll.addEventListener('scroll', () => {
					if (scrollSaveFrame) {
						window.cancelAnimationFrame(scrollSaveFrame);
					}

					scrollSaveFrame = window.requestAnimationFrame(() => {
						scrollSaveFrame = 0;
						saveScrollLeft(chartScroll.scrollLeft);
					});
				}, { passive: true });

				window.addEventListener('beforeunload', () => {
					saveScrollLeft(chartScroll.scrollLeft);
				});
			}

			window.addEventListener("resize", scheduleViewportFit, { passive: true });
			window.addEventListener("orientationchange", scheduleViewportFit, { passive: true });
			if (window.visualViewport) {
				window.visualViewport.addEventListener("resize", scheduleViewportFit, { passive: true });
			}
			if (typeof mobileViewportQuery.addEventListener === "function") {
				mobileViewportQuery.addEventListener("change", syncRangeModeWithViewport);
			} else if (typeof mobileViewportQuery.addListener === "function") {
				mobileViewportQuery.addListener(syncRangeModeWithViewport);
			}
			window.addEventListener("message", (event) => {
				const data = event && event.data ? event.data : null;
				const type = typeof data === "string" ? data : data && data.type;
				if (type !== "powerbuddy-modal-opened") return;

				scheduleViewportFit();
				window.setTimeout(scheduleViewportFit, 80);
				window.setTimeout(scheduleViewportFit, 180);
			});
			scheduleViewportFit();
		})();

		(function () {
			const modal = document.getElementById('pbActionModal');
			if (!modal) return;

			const closeBtn = document.getElementById('pbActionModalClose');
			const slot = document.getElementById('pbActionSlot');
			const currentActionChip = document.getElementById('pbCurrentActionChip');
			const actionHero = document.getElementById('pbActionHero');
			const actionDay = document.getElementById('pbActionDay');
			const actionPrice = document.getElementById('pbActionPrice');
			const actionCategory = document.getElementById('pbActionCategory');
			const actionManualChip = document.getElementById('pbActionManualChip');
			const status = document.getElementById('pbActionModalStatus');
			const loginPanel = document.getElementById('pbActionLoginPanel');
			const editorPanel = document.getElementById('pbActionEditorPanel');
			const loginForm = document.getElementById('pbActionLoginForm');
			const loginPassword = document.getElementById('pbActionLoginPassword');
			const loginSubmit = document.getElementById('pbActionLoginSubmit');
			const choiceButtons = Array.from(modal.querySelectorAll('#pbActionChoices .pb-action-choice'));
			const otherChoiceButtons = Array.from(modal.querySelectorAll('#pbActionOtherChoices .pb-action-choice'));
			const otherSection = document.getElementById('pbActionOtherSection');
			const primaryLabel = document.getElementById('pbActionPrimaryLabel');
			const otherLabel = document.getElementById('pbActionOtherLabel');
			const durationButtons = Array.from(modal.querySelectorAll('.pb-action-duration'));
			const saveActionButton = document.getElementById('pbActionSave');
			const busyOverlay = document.getElementById('pbActionBusy');
			const busyText = document.getElementById('pbActionBusyText');
			const rangeSection = document.getElementById('pbActionRangeSection');
			const endSelect = document.getElementById('pbActionEndSelect');
			const actionRiskConfirm = document.getElementById('pbActionRiskConfirm');
			const actionRiskTitle = document.getElementById('pbActionRiskTitle');
			const actionRiskText = document.getElementById('pbActionRiskText');
			const actionRiskCancel = document.getElementById('pbActionRiskCancel');
			const actionRiskContinue = document.getElementById('pbActionRiskContinue');
			const actionChoices = modal.querySelector('#pbActionChoices');
			const actionTargets = Array.from(document.querySelectorAll('.bar-wrapper.is-action-editable'));
			const chart = document.getElementById('priceChart');
			const chartRunToggle = document.getElementById('pbChartRunToggle');
			const chartStartBtn = document.getElementById('pbChartStartBtn');
			const chartPausedPanel = document.getElementById('pbChartPausedPanel');
			const controlConfirmModal = document.getElementById('pbControlConfirmModal');
			const controlConfirmClose = document.getElementById('pbControlConfirmClose');
			const controlConfirmTitle = document.getElementById('pbControlConfirmTitle');
			const controlConfirmText = document.getElementById('pbControlConfirmText');
			const controlConfirmCategory = document.getElementById('pbControlConfirmCategory');
			const controlConfirmAction = document.getElementById('pbControlConfirmAction');
			const controlConfirmPrice = document.getElementById('pbControlConfirmPrice');
			const controlConfirmCancel = document.getElementById('pbControlConfirmCancel');
			const controlConfirmContinue = document.getElementById('pbControlConfirmContinue');

			let activeAction = 'auto';
			let currentAction = 'auto';
			let activeDuration = 'full';
			let currentDuration = 'full';
			let activeOther = 'auto';
			let currentOther = '';
			let barFirstAction = 'auto';
			let barSecondAction = 'auto';
			let activeSlotLabel = '';
			let activeActionId = '';
			let activeStartTime = '';
			let rangeTargets = [];
			let activeCategory = '';
			let activePrice = null;
			let isSaving = false;
			let isControlBusy = false;
			let actionRiskConfirmPending = null;
			let controlConfirmPending = null;
			let modalMode = 'action';
			let pendingControlCommand = '';
			let isPowerBuddyPaused = chart ? chart.getAttribute('data-is-paused') === '1' : false;
			let currentControlAction = chart ? (chart.getAttribute('data-current-action') || '').toLowerCase() : '';
			let currentControlCategory = chart ? (chart.getAttribute('data-current-category') || '').toLowerCase() : '';
			let currentControlPrice = chart ? Number.parseFloat(chart.getAttribute('data-current-price') || '') : Number.NaN;
			const expensiveChargeThresholdKr = 2.5;

			const cheapDischargeThresholdKr = 1.5;

			function persistChartScrollForReload() {
				if (!chart) {
					return;
				}

				const scrollEl = chart.querySelector('.chart-scroll');
				if (!scrollEl) {
					return;
				}

				const isOverview = chart.getAttribute('data-overview-mode') === '1';
				const storageKey = isOverview ? 'pb-chart-scroll-overview' : 'pb-chart-scroll';
				try {
					window.sessionStorage.setItem(storageKey, String(Math.max(0, scrollEl.scrollLeft || 0)));
				} catch (_) {
					// Ignore storage errors.
				}
			}

			function actionIconSvg(actionName) {
				switch ((actionName || '').toLowerCase()) {
					case 'charge':
						return '<svg viewBox="0 0 16 16"><path d="M8 13V3"></path><path d="M4.5 6.5L8 3l3.5 3.5"></path></svg>';
					case 'discharge':
						return '<svg viewBox="0 0 16 16"><path d="M8 3v10"></path><path d="M4.5 9.5L8 13l3.5-3.5"></path></svg>';
					case 'hold':
						return '<svg viewBox="0 0 16 16"><path d="M6 3v10"></path><path d="M10 3v10"></path></svg>';
					case 'auto':
					default:
						return '<svg viewBox="0 0 16 16"><path d="M12.8 5.2A5 5 0 0 0 4.2 3.8"></path><path d="M4.1 1.8V4h2.2"></path><path d="M3.2 10.8A5 5 0 0 0 11.8 12.2"></path><path d="M11.9 14.2V12h-2.2"></path></svg>';
				}
			}

			function dashboardSlotKey(dateValue) {
				const year = dateValue.getFullYear();
				const month = String(dateValue.getMonth() + 1).padStart(2, '0');
				const day = String(dateValue.getDate()).padStart(2, '0');
				const hour = String(dateValue.getHours()).padStart(2, '0');
				return `${year}-${month}-${day}T${hour}.00.00`;
			}

			const heroRibbon = document.querySelector('.hero-action-ribbon');

			if (isPowerBuddyPaused && heroRibbon) {
				heroRibbon.classList.remove('charge', 'discharge', 'hold', 'auto');
				heroRibbon.classList.add('auto');
				const span = heroRibbon.querySelector('span');
				if (span) span.textContent = pbT('action.auto');
			}

			function setHeroRibbon(actionName, label) {
				if (!heroRibbon) return;
				heroRibbon.classList.remove('charge', 'discharge', 'hold', 'auto');
				const normalized = (actionName || '').toLowerCase();
				if (normalized) heroRibbon.classList.add(normalized);
				const span = heroRibbon.querySelector('span');
				if (span) span.textContent = label || '';
			}

			function setPowerBuddyPausedUi(paused) {
				isPowerBuddyPaused = !!paused;
				if (!chart) return;

				chart.classList.toggle('is-paused', isPowerBuddyPaused);
				chart.setAttribute('data-is-paused', isPowerBuddyPaused ? '1' : '0');

				if (isPowerBuddyPaused) {
					setHeroRibbon('auto', pbT('action.auto'));
				} else if (heroRibbon) {
					const origAction = heroRibbon.getAttribute('data-action') || '';
					const origLabel = heroRibbon.getAttribute('data-action-label') || origAction;
					setHeroRibbon(origAction, origLabel);
				}

				if (chartPausedPanel) {
					chartPausedPanel.style.display = isPowerBuddyPaused ? 'flex' : 'none';
				}

				if (chartRunToggle) {
					if (isPowerBuddyPaused) {
						chartRunToggle.style.visibility = 'hidden';
						chartRunToggle.style.pointerEvents = 'none';
						chartRunToggle.setAttribute('data-command', 'start');
						chartRunToggle.setAttribute('title', pbT('chart.start'));
						chartRunToggle.setAttribute('aria-label', pbT('chart.start'));
						chartRunToggle.innerHTML = '<span class="pb-icon" aria-hidden="true"><svg viewBox="0 0 16 16" xmlns="http://www.w3.org/2000/svg"><path d="M5 3.5L12 8L5 12.5V3.5Z"></path></svg></span><span>' + pbT('chart.startShort') + '</span>';
					} else {
						chartRunToggle.style.visibility = '';
						chartRunToggle.style.pointerEvents = '';
						chartRunToggle.setAttribute('data-command', 'pause');
						chartRunToggle.setAttribute('title', pbT('chart.pauseTitle'));
						chartRunToggle.setAttribute('aria-label', pbT('chart.pauseTitle'));
						chartRunToggle.innerHTML = '<span class="pb-icon" aria-hidden="true"><svg viewBox="0 0 16 16" xmlns="http://www.w3.org/2000/svg"><rect x="4" y="3" width="3" height="10" rx="1"></rect><rect x="9" y="3" width="3" height="10" rx="1"></rect></svg></span><span>' + pbT('chart.pause') + '</span>';
					}
				}
			}

			function updateBodyScrollLock() {
				const actionOpen = modal && modal.classList.contains('open');
				const controlOpen = controlConfirmModal && controlConfirmModal.classList.contains('open');
				const isLocked = actionOpen || controlOpen;
				document.body.style.overflow = isLocked ? 'hidden' : '';
				document.body.classList.toggle('pb-modal-open', isLocked);
			}

			function setControlButtonsDisabled(disabled) {
				if (chartRunToggle) {
					chartRunToggle.disabled = disabled;
				}
				if (chartStartBtn) {
					chartStartBtn.disabled = disabled;
				}
			}

			function currentControlActionLabel() {
				return pbT(['charge', 'discharge', 'hold'].includes(currentControlAction) ? `action.${currentControlAction}` : 'action.auto');
			}

			function currentControlCategoryLabel(inline) {
				if (!['low', 'medium', 'high', 'peak'].includes(currentControlCategory)) {
					return '';
				}
				return pbT(`category.${currentControlCategory}${inline ? '.inline' : ''}`);
			}

			function currentControlCategoryBadgeLabel() {
				const label = currentControlCategoryLabel();
				if (!label) {
					return pbT('control.currentHour');
				}

				return pbT('price.badge', { label: `${label.charAt(0).toUpperCase()}${label.slice(1)}` });
			}

			function closeControlConfirmModal() {
				if (!controlConfirmModal) {
					controlConfirmPending = null;
					return;
				}

				controlConfirmModal.classList.remove('open');
				controlConfirmModal.setAttribute('aria-hidden', 'true');
				controlConfirmPending = null;
				updateBodyScrollLock();
			}

			function pauseConfirmContent() {
				const category = currentControlCategoryLabel(true);
				const priceValue = Number.isFinite(currentControlPrice) ? formatPriceKr(currentControlPrice) : '';
				const priceTo = priceValue ? pbT('control.suffixTo', { price: priceValue }) : '';
				const priceAt = priceValue ? pbT('control.suffixAt', { price: priceValue }) : '';
				const favorable = currentControlCategory === 'low' || currentControlCategory === 'medium';
				let key = '';

				if (favorable && currentControlAction === 'charge') {
					key = 'control.pauseCharge';
				} else if (favorable && currentControlAction === 'hold') {
					key = 'control.pauseHoldGood';
				} else if (currentControlCategory === 'high' && currentControlAction === 'hold') {
					key = 'control.pauseHoldHigh';
				} else if (currentControlCategory === 'high' && currentControlAction === 'discharge') {
					key = 'control.pauseDischargeHigh';
				} else if (currentControlCategory === 'peak' && currentControlAction === 'discharge') {
					key = 'control.pauseDischargePeak';
				}

				if (!key) {
					return {
						title: pbT('control.confirmPause'),
						text: pbT('control.pauseGeneric.text', { price: priceAt })
					};
				}

				return {
					title: pbT(`${key}.title`),
					text: pbT(`${key}.text`, { category, price: priceTo })
				};
			}

			async function openControlConfirmDialog() {
				if (!controlConfirmModal || !controlConfirmClose || !controlConfirmTitle || !controlConfirmText || !controlConfirmCategory || !controlConfirmAction || !controlConfirmPrice || !controlConfirmCancel || !controlConfirmContinue) {
					const content = pauseConfirmContent();
					return window.confirm(content.text);
				}

				if (controlConfirmPending) {
					return controlConfirmPending;
				}

				const content = pauseConfirmContent();
				const priceLabel = Number.isFinite(currentControlPrice) ? formatPriceKr(currentControlPrice) : '';

				controlConfirmTitle.textContent = content.title;
				controlConfirmText.textContent = content.text;
				controlConfirmCategory.textContent = currentControlCategoryBadgeLabel();
				controlConfirmCategory.classList.remove('low', 'medium', 'high', 'peak');
				if (currentControlCategory === 'low' || currentControlCategory === 'medium' || currentControlCategory === 'high' || currentControlCategory === 'peak') {
					controlConfirmCategory.classList.add(currentControlCategory);
				}
				controlConfirmAction.className = `pb-current-action-chip ${(currentControlAction || 'auto')}`;
				controlConfirmAction.innerHTML = `<span class="chip-icon" aria-hidden="true">${actionIconSvg(currentControlAction || 'auto')}</span><span class="chip-label">${currentControlActionLabel()}</span>`;

				if (priceLabel) {
					controlConfirmPrice.hidden = false;
					controlConfirmPrice.textContent = priceLabel;
				} else {
					controlConfirmPrice.hidden = true;
					controlConfirmPrice.textContent = '';
				}

				controlConfirmContinue.textContent = pbT('control.yesPause');
				controlConfirmModal.classList.add('open');
				controlConfirmModal.setAttribute('aria-hidden', 'false');
				updateBodyScrollLock();

				controlConfirmPending = new Promise((resolve) => {
					const cleanup = (result) => {
						controlConfirmClose.removeEventListener('click', onCancel);
						controlConfirmCancel.removeEventListener('click', onCancel);
						controlConfirmContinue.removeEventListener('click', onContinue);
						controlConfirmModal.removeEventListener('click', onBackdrop);
						document.removeEventListener('keydown', onKeydown);
						closeControlConfirmModal();
						resolve(result);
					};

					const onCancel = () => cleanup(false);
					const onContinue = () => cleanup(true);
					const onBackdrop = (event) => {
						if (event.target === controlConfirmModal) {
							cleanup(false);
						}
					};
					const onKeydown = (event) => {
						if (event.key === 'Escape') {
							event.preventDefault();
							cleanup(false);
						}
					};

					controlConfirmClose.addEventListener('click', onCancel);
					controlConfirmCancel.addEventListener('click', onCancel);
					controlConfirmContinue.addEventListener('click', onContinue);
					controlConfirmModal.addEventListener('click', onBackdrop);
					document.addEventListener('keydown', onKeydown);
					window.setTimeout(() => controlConfirmContinue.focus(), 0);
				});

				return controlConfirmPending;
			}

			// A pause always asks first, also while PowerBuddy only follows the plan
			async function confirmPausePowerBuddyAction() {
				return openControlConfirmDialog();
			}

			function openControlLoginModal(command) {
				modalMode = 'control-login';
				pendingControlCommand = (command || '').toLowerCase();
				const loginModalAction = pendingControlCommand === 'pause'
					? (currentControlAction || 'auto')
					: (isPowerBuddyPaused ? 'hold' : 'auto');
				hideActionRiskConfirm();
				if (slot) {
					slot.textContent = pbT('control.title');
				}
				setSlotCategory('');
				setCurrentActionChip(loginModalAction);
				if (editorPanel) {
					editorPanel.style.display = 'none';
				}
				if (loginPanel) {
					loginPanel.style.display = '';
				}
				modal.classList.add('open');
				modal.setAttribute('aria-hidden', 'false');
				updateBodyScrollLock();
				setStatus(pbT(command === 'pause' ? 'control.loginPause' : 'control.loginStart'), false);
				if (loginPassword) {
					window.setTimeout(() => {
						loginPassword.focus();
						loginPassword.select();
					}, 0);
				}
			}

			async function executePowerBuddyControl(command) {
				const normalized = (command || '').toLowerCase();
				if (normalized !== 'pause' && normalized !== 'start') {
					return;
				}

				if (isControlBusy) {
					return;
				}

				isControlBusy = true;
				setControlButtonsDisabled(true);
				try {
					const body = new URLSearchParams();
					body.set('command', normalized);
					const res = await fetch('?action=planning-control', {
						method: 'POST',
						headers: { 'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8' },
						body: body.toString()
					});
					const data = await res.json();

					if (res.ok && data && data.ok) {
						setPowerBuddyPausedUi(!!data.isPaused);
						setStatus('', false);
						return;
					}

					if (data && data.error === 'unauthorized') {
						openControlLoginModal(normalized);
						return;
					}

					const attempted = data && Array.isArray(data.attempted) && data.attempted.length
						? ` (${data.attempted.slice(0, 2).join(' · ')})`
						: '';
					const errCode = data && (data.error || data.message || data.statusCode)
						? String(data.error || data.message || data.statusCode)
						: 'control_failed';
					setStatus(pbT('control.switchFailed', { code: errCode, attempted }), true);
				} catch (_) {
					setStatus(pbT('control.switchFailedShort'), true);
				} finally {
					isControlBusy = false;
					setControlButtonsDisabled(false);
				}
			}

			async function requestControl(command) {
				const normalized = (command || '').toLowerCase();

				let authorized = false;
				try {
					authorized = await requestAuthStatus();
				} catch (_) {
					authorized = false;
				}

				if (!authorized) {
					openControlLoginModal(normalized);
					return;
				}

				if (normalized === 'pause') {
					const confirmed = await confirmPausePowerBuddyAction();
					if (!confirmed) {
						return;
					}
				}

				await executePowerBuddyControl(normalized);
			}

			function hideActionRiskConfirm() {
				if (actionRiskConfirm) {
					actionRiskConfirm.hidden = true;
				}
				actionRiskConfirmPending = null;
			}

			function isCurrentHourSelection() {
				if (!activeStartTime) {
					return false;
				}

				const slotTime = new Date(activeStartTime);
				if (Number.isNaN(slotTime.getTime())) {
					return false;
				}

				const now = new Date();
				return slotTime.getFullYear() === now.getFullYear()
					&& slotTime.getMonth() === now.getMonth()
					&& slotTime.getDate() === now.getDate()
					&& slotTime.getHours() === now.getHours();
			}

			function isExpensiveSelection() {
				if (typeof activePrice !== 'number' || Number.isNaN(activePrice)) {
					return false;
				}

				if (activeCategory === 'peak') {
					return true;
				}

				const expensiveCategory = activeCategory === 'high' || activeCategory === 'peak';
				return expensiveCategory && activePrice >= expensiveChargeThresholdKr;
			}

			function isVeryExpensiveSelection() {
				return activeCategory === 'peak';
			}

			function isExpensiveHoldSelection() {
				return activeCategory === 'high' || activeCategory === 'peak';
			}

			function isCheapDischargeSelection() {
				if (typeof activePrice !== 'number' || Number.isNaN(activePrice)) {
					return false;
				}

				return activeCategory === 'low' && activePrice <= cheapDischargeThresholdKr;
			}

			function formatPriceKr(priceValue) {
				if (typeof priceValue !== 'number' || Number.isNaN(priceValue)) {
					return pbT('price.unknown');
				}

				return `${pbDecimal(priceValue.toFixed(2))} kr/kWh`;
			}

			async function confirmRiskAction(options) {
				const title = options && options.title ? options.title : pbT('confirm.title');
				const text = options && options.text ? options.text : pbT('confirm.text');
				const continueLabel = options && options.continueLabel ? options.continueLabel : pbT('common.confirmYes');
				const fallbackMessage = options && options.fallbackMessage ? options.fallbackMessage : text;

				if (!actionRiskConfirm || !actionRiskCancel || !actionRiskContinue || !actionRiskTitle || !actionRiskText) {
					return window.confirm(fallbackMessage);
				}

				if (actionRiskConfirmPending) {
					return actionRiskConfirmPending;
				}

				actionRiskTitle.textContent = title;
				actionRiskText.textContent = text;
				actionRiskContinue.textContent = continueLabel;
				actionRiskConfirm.hidden = false;
				actionRiskCancel.focus();

				actionRiskConfirmPending = new Promise((resolve) => {
					const onCancel = () => {
						cleanup(false);
					};
					const onContinue = () => {
						cleanup(true);
					};
					const onKeydown = (event) => {
						if (event.key === 'Escape') {
							event.preventDefault();
							cleanup(false);
						}
					};

					const cleanup = (result) => {
						actionRiskCancel.removeEventListener('click', onCancel);
						actionRiskContinue.removeEventListener('click', onContinue);
						document.removeEventListener('keydown', onKeydown);
						hideActionRiskConfirm();
						resolve(result);
					};

					actionRiskCancel.addEventListener('click', onCancel);
					actionRiskContinue.addEventListener('click', onContinue);
					document.addEventListener('keydown', onKeydown);
				});

				return actionRiskConfirmPending;
			}

			async function confirmDischargeAction() {
				const isCurrentHour = isCurrentHourSelection();
				const cheapDischarge = isCheapDischargeSelection();
				const price = formatPriceKr(activePrice);
				return confirmRiskAction({
					title: pbT(cheapDischarge ? 'risk.discharge.cheapTitle' : 'risk.discharge.forcedTitle'),
					text: cheapDischarge ? pbT('risk.discharge.cheapText', { price }) : pbT('risk.discharge.forcedText'),
					continueLabel: pbT(isCurrentHour ? 'risk.discharge.yesStart' : 'risk.discharge.yesPlan'),
					fallbackMessage: cheapDischarge
						? pbT(isCurrentHour ? 'risk.discharge.nowCheap' : 'risk.discharge.planCheap', { price })
						: pbT(isCurrentHour ? 'risk.discharge.nowForced' : 'risk.discharge.planForced')
				});
			}

			async function confirmChargeAtExpensivePriceAction() {
				const isCurrentHour = isCurrentHourSelection();
				const price = formatPriceKr(activePrice);
				const veryExpensive = isVeryExpensiveSelection();
				return confirmRiskAction({
					title: pbT(veryExpensive ? 'risk.charge.veryExpensiveTitle' : 'risk.charge.expensiveTitle'),
					text: pbT(veryExpensive ? 'risk.charge.veryExpensiveText' : 'risk.charge.expensiveText', { price }),
					continueLabel: pbT(isCurrentHour ? 'risk.charge.yesStart' : 'risk.charge.yesPlan'),
					fallbackMessage: pbT(`risk.charge.${isCurrentHour ? 'now' : 'plan'}${veryExpensive ? 'VeryExpensive' : 'Expensive'}`, { price })
				});
			}

			async function confirmHoldAtExpensivePriceAction() {
				const isCurrentHour = isCurrentHourSelection();
				const price = formatPriceKr(activePrice);
				const veryExpensive = isVeryExpensiveSelection();
				return confirmRiskAction({
					title: pbT(veryExpensive ? 'risk.hold.veryExpensiveTitle' : 'risk.hold.expensiveTitle'),
					text: pbT(veryExpensive ? 'risk.hold.veryExpensiveText' : 'risk.hold.expensiveText', { price }),
					continueLabel: pbT(isCurrentHour ? 'risk.hold.yesStart' : 'risk.hold.yesPlan'),
					fallbackMessage: pbT(`risk.hold.${isCurrentHour ? 'now' : 'plan'}${veryExpensive ? 'VeryExpensive' : 'Expensive'}`, { price })
				});
			}

			function actionLabel(actionName) {
				const name = (actionName || '').toLowerCase();
				return pbT(['charge', 'discharge', 'hold', 'auto'].includes(name) ? `action.${name}` : 'action.unknown');
			}

			function setSlotCategory(categoryName) {
				const target = actionHero || slot;
				if (!target) return;
				target.classList.remove('low', 'medium', 'high', 'peak');
				const normalized = (categoryName || '').toLowerCase();
				const known = normalized === 'low' || normalized === 'medium' || normalized === 'high' || normalized === 'peak';
				if (known) target.classList.add(normalized);
				if (actionCategory) actionCategory.textContent = known ? pbT(`category.label.${normalized}`) : '';
			}

			function renderActionHero(target) {
				const m = /^(\d{1,2})[.:](\d{2})/.exec(activeSlotLabel || '');
				if (slot) {
					slot.textContent = m
						? `${m[1].padStart(2, '0')}.00–${String((Number(m[1]) + 1) % 24).padStart(2, '0')}.00`
						: (activeSlotLabel || '–');
				}
				if (actionDay) {
					const day = target ? (target.getAttribute('data-day') || '') : '';
					actionDay.textContent = day === 'tomorrow' ? pbT('action.tomorrow') : (day === 'today' ? pbT('action.today') : '');
					actionDay.hidden = !day;
				}
				if (actionPrice) {
					actionPrice.textContent = Number.isFinite(activePrice) ? `${pbDecimal(activePrice.toFixed(2))} kr` : '–';
				}
				if (actionManualChip) {
					actionManualChip.hidden = !(target && target.classList.contains('is-user-set'));
				}
			}

			function fillActionChip(chip, actionName, prefix) {
				chip.classList.remove('charge', 'discharge', 'hold', 'auto');
				const normalized = (actionName || 'auto').toLowerCase();
				if (normalized === 'charge' || normalized === 'discharge' || normalized === 'hold' || normalized === 'auto') {
					chip.classList.add(normalized);
				}
				const prefixHtml = prefix ? `<span class="chip-half">${prefix}</span>` : '';
				chip.innerHTML = `${prefixHtml}<span class="chip-icon" aria-hidden="true">${actionIconSvg(normalized)}</span><span class="chip-label">${actionLabel(normalized)}</span>`;
			}

			function setCurrentActionChip(firstName, secondName) {
				if (!currentActionChip) return;
				let secondChip = document.getElementById('pbCurrentActionChipSecond');
				const first = (firstName || 'auto').toLowerCase();
				const second = (secondName || first).toLowerCase();
				const split = first !== second;
				const m = /^(\d{1,2})[.:](\d{2})/.exec(activeSlotLabel || '');
				const hh = m ? m[1].padStart(2, '0') : '';
				const nextHh = m ? String((Number(m[1]) + 1) % 24).padStart(2, '0') : '';
				fillActionChip(currentActionChip, first, split && hh ? `${hh}.00–${hh}.30` : '');
				if (split) {
					if (!secondChip) {
						secondChip = document.createElement('span');
						secondChip.id = 'pbCurrentActionChipSecond';
						secondChip.className = 'pb-current-action-chip';
						currentActionChip.insertAdjacentElement('afterend', secondChip);
					}
					fillActionChip(secondChip, second, hh ? `${hh}.30–${nextHh}.00` : '');
					secondChip.hidden = false;
				} else if (secondChip) {
					secondChip.hidden = true;
				}
			}

			function setStatus(message, isError) {
				if (!status) return;
				status.textContent = message || '';
				status.style.color = isError ? '#fca5a5' : '#cbd5e1';
			}

			function barIsFull() {
				return barFirstAction === barSecondAction && currentDuration === 'full';
			}

			function rangeExtra() {
				return endSelect ? Number.parseInt(endSelect.value || '0', 10) || 0 : 0;
			}

			function isRangeActive() {
				return activeDuration === 'full' && rangeExtra() > 0;
			}

			function buildRangeOptions(startTime) {
				rangeTargets = [];
				if (!endSelect) return;
				endSelect.innerHTML = '';
				const idx = actionTargets.findIndex((t) => (t.getAttribute('data-start-time') || '') === startTime);
				if (idx < 0) {
					if (rangeSection) rangeSection.hidden = true;
					return;
				}
				const day = actionTargets[idx].getAttribute('data-day') || '';
				const addOption = (value, label) => {
					const opt = document.createElement('option');
					opt.value = String(value);
					opt.textContent = label;
					endSelect.appendChild(opt);
				};
				const endLabel = (t) => {
					const m = /T(\d{2})\./.exec(t.getAttribute('data-start-time') || '');
					return m ? `${String((Number(m[1]) + 1) % 24).padStart(2, '0')}.00` : '';
				};
				addOption(0, endLabel(actionTargets[idx]));
				for (let i = idx + 1; i < actionTargets.length; i += 1) {
					const t = actionTargets[i];
					if ((t.getAttribute('data-day') || '') !== day) break;
					rangeTargets.push(t);
					addOption(rangeTargets.length, endLabel(t));
				}
				endSelect.value = '0';
				if (rangeSection) rangeSection.hidden = rangeTargets.length === 0;
			}

			function hasActionChanges() {
				if (isRangeActive()) return true;
				const nextSecond = activeDuration === 'split' ? activeOther : activeAction;
				return activeAction !== barFirstAction || nextSecond !== barSecondAction;
			}

			function updateActionSaveVisibility() {
				if (!saveActionButton) return;
				saveActionButton.hidden = activeDuration === 'full' || !hasActionChanges();
			}

			function halfRange(half) {
				const m = /^(\d{1,2})[.:](\d{2})/.exec(activeSlotLabel || '');
				if (!m) return '';
				const hh = m[1].padStart(2, '0');
				const nextHh = String((Number(m[1]) + 1) % 24).padStart(2, '0');
				return half === 'first' ? ` (${hh}.00–${hh}.30)` : (half === 'second' ? ` (${hh}.30–${nextHh}.00)` : ` (${hh}.00–${nextHh}.00)`);
			}

			function renderActionLabels() {
				const split = activeDuration === 'split';
				if (primaryLabel) {
					primaryLabel.textContent = pbT(split ? 'action.forFirstHalf' : 'action.forFull') + halfRange(split ? 'first' : 'full');
					primaryLabel.setAttribute('data-half', split ? 'first' : 'full');
				}
				if (otherLabel) {
					otherLabel.textContent = pbT('action.forSecondHalf') + halfRange('second');
					otherLabel.setAttribute('data-half', 'second');
				}
				if (otherSection) {
					otherSection.hidden = !split;
				}
			}

			function setSelectedOther(nextAction) {
				activeOther = (nextAction || 'auto').trim().toLowerCase();
				otherChoiceButtons.forEach((btn) => {
					const isSelected = (btn.getAttribute('data-action') || '').trim().toLowerCase() === activeOther;
					const isCurrent = (btn.getAttribute('data-action') || '').trim().toLowerCase() === barSecondAction;
					const lock = isCurrent && isSelected;
					btn.classList.toggle('is-selected', isSelected && !lock);
					btn.classList.toggle('is-current', lock);
					btn.setAttribute('aria-checked', isSelected ? 'true' : 'false');
					btn.disabled = lock || isSaving;
				});
				updateActionSaveVisibility();
			}

			function setSelectedAction(nextAction) {
				activeAction = (nextAction || 'auto').trim().toLowerCase();
				choiceButtons.forEach((btn) => {
					const actionName = (btn.getAttribute('data-action') || '').trim().toLowerCase();
					const isSelected = actionName === activeAction;
					const isCurrent = actionName === barFirstAction && (activeDuration === 'split' || barIsFull()) && !isRangeActive();
					const isUnchangedCurrent = isCurrent && isSelected;
					btn.classList.toggle('is-selected', isSelected && !isUnchangedCurrent);
					btn.classList.toggle('is-current', isUnchangedCurrent);
					btn.setAttribute('aria-checked', isSelected ? 'true' : 'false');
					btn.tabIndex = (isUnchangedCurrent || isSaving) ? -1 : 0;
					btn.disabled = isUnchangedCurrent || isSaving;
					btn.setAttribute('aria-disabled', (isUnchangedCurrent || isSaving) ? 'true' : 'false');
				});
				durationButtons.forEach((btn) => {
					const blocked = isSaving || (btn.getAttribute('data-duration') === 'split' && isRangeActive());
					btn.disabled = blocked;
					btn.setAttribute('aria-disabled', blocked ? 'true' : 'false');
				});
				updateActionSaveVisibility();
			}

			function setSelectedDuration(nextDuration) {
				const previousDuration = activeDuration;
				activeDuration = nextDuration === 'split' ? 'split' : 'full';
				durationButtons.forEach((btn) => {
					const isSelected = btn.getAttribute('data-duration') === activeDuration;
					btn.classList.toggle('is-selected', isSelected);
					btn.setAttribute('aria-checked', isSelected ? 'true' : 'false');
				});
				if (previousDuration !== activeDuration && activeDuration === 'split') {
					setSelectedOther(barIsFull() ? 'auto' : barSecondAction);
				}
				if (activeDuration === 'split' && endSelect) endSelect.value = '0';
				if (rangeSection) rangeSection.hidden = activeDuration === 'split' || rangeTargets.length === 0;
				renderActionLabels();
				setSelectedAction(activeAction);
			}

			function updateActionChoicesLayout() {
				choiceButtons.forEach((btn) => btn.classList.remove('is-full-width'));
			}

			function showLoginPanel() {
				if (loginPanel) loginPanel.style.display = '';
				if (editorPanel) editorPanel.style.display = 'none';
				if (loginPassword) {
					window.setTimeout(() => {
						loginPassword.focus();
						loginPassword.select();
					}, 0);
				}
			}

			function showEditorPanel() {
				if (loginPanel) loginPanel.style.display = 'none';
				if (editorPanel) editorPanel.style.display = '';
			}

			async function requestAuthStatus() {
				const res = await fetch('?action=planning-auth-status', { cache: 'no-store' });
				if (!res.ok) return false;
				const data = await res.json();
				if (data && typeof window.powerBuddyApplyBatteryLinkTarget === 'function') {
					window.powerBuddyApplyBatteryLinkTarget(data.battery_link || '');
				}
				return !!(data && data.authorized);
			}

			async function refreshAuthPanel() {
				setStatus('', false);
				try {
					const authorized = await requestAuthStatus();
					if (authorized) {
						showEditorPanel();
						setStatus('', false);
					} else {
						showLoginPanel();
						setStatus(pbT('action.hintLogin'), false);
					}
				} catch (_) {
					showLoginPanel();
					setStatus(pbT('login.checkFailed'), true);
				}
			}

			function openModal(actionId, startTime, actionLabel, firstAction, secondAction, durationName, categoryName, priceValue) {
				modalMode = 'action';
				pendingControlCommand = '';
				hideActionRiskConfirm();
				activeActionId = actionId || '';
				activeStartTime = startTime || '';
				activeCategory = (categoryName || '').toLowerCase();
				activePrice = Number.isFinite(priceValue) ? priceValue : null;
				barFirstAction = (firstAction || 'auto').trim().toLowerCase();
				barSecondAction = (secondAction || barFirstAction).trim().toLowerCase();
				currentDuration = durationName === 'full' || !durationName ? 'full' : 'split';
				if (barFirstAction !== barSecondAction) currentDuration = 'split';
				activeSlotLabel = actionLabel || '';
				activeDuration = currentDuration;
				buildRangeOptions(activeStartTime);
				activeAction = barFirstAction;
				activeOther = barSecondAction;
				renderActionLabels();
				setSelectedOther(activeOther);
				setSelectedDuration(currentDuration);
				setCurrentActionChip(barFirstAction, barSecondAction);
				renderActionHero(actionTargets.find((t) => (t.getAttribute('data-start-time') || '') === activeStartTime) || null);
				setSlotCategory(activeCategory);
				updateActionChoicesLayout();
				modal.classList.add('open');
				modal.setAttribute('aria-hidden', 'false');
				updateBodyScrollLock();
				refreshAuthPanel();
			}

			function closeModal() {
				hideActionRiskConfirm();
				modalMode = 'action';
				pendingControlCommand = '';
				modal.classList.remove('open');
				modal.setAttribute('aria-hidden', 'true');
				updateBodyScrollLock();
				setSlotCategory('');
				setStatus('', false);
				const activeEl = document.activeElement;
				if (activeEl && activeEl instanceof HTMLElement && activeEl.classList.contains('bar-wrapper')) {
					activeEl.blur();
				}
			}

			actionTargets.forEach((target) => {
				target.tabIndex = 0;
				target.setAttribute('role', 'button');
				target.setAttribute('aria-label', pbT('action.editFor', { slot: target.getAttribute('data-hour-label') || pbT('action.editForDefault') }));

				const openFromTarget = () => {
					const actionId = target.getAttribute('data-action-id') || '';
					const startTime = target.getAttribute('data-start-time') || '';
					const actionLabel = target.getAttribute('data-hour-label') || '';
					const firstAction = (target.getAttribute('data-action-first') || target.getAttribute('data-action') || 'auto').toLowerCase();
					const secondAction = (target.getAttribute('data-action-second') || firstAction).toLowerCase();
					const durationName = target.getAttribute('data-action-duration') || 'full';
					const category = (target.getAttribute('data-category') || '').toLowerCase();
					const priceRaw = target.getAttribute('data-price') || '';
					// data-price is in øre per kWh; the modal and its confirmations work in kr.
					const priceValue = Number.parseFloat(priceRaw) / 100;
					openModal(actionId, startTime, actionLabel, firstAction, secondAction, durationName, category, priceValue);
				};

				target.addEventListener('click', openFromTarget);
				target.addEventListener('keydown', (event) => {
					if (event.key === 'Enter' || event.key === ' ') {
						event.preventDefault();
						openFromTarget();
					}
				});
			});

			async function confirmActionRisks(actionName) {
				if (actionName === 'discharge' && !(await confirmDischargeAction())) return false;
				if (actionName === 'charge' && isExpensiveSelection() && !(await confirmChargeAtExpensivePriceAction())) return false;
				if (actionName === 'hold' && isExpensiveHoldSelection() && !(await confirmHoldAtExpensivePriceAction())) return false;
				return true;
			}

			async function saveActionSelection(nextAction) {
				if (isSaving) return;
				const normalizedAction = (nextAction || 'auto').toLowerCase();
				if (!hasActionChanges()) {
					return;
				}
				const split = activeDuration === 'split';
				const rangeActive = isRangeActive();
				if ((rangeActive || normalizedAction !== barFirstAction) && !(await confirmActionRisks(normalizedAction))) {
					return;
				}
				if (split && activeOther !== barSecondAction && !(await confirmActionRisks(activeOther))) {
					return;
				}

				setSelectedAction(normalizedAction);
				isSaving = true;
				if (saveActionButton) saveActionButton.disabled = true;
				setStatus(pbT('action.saving'), false);
				const setBusy = (on, text) => {
					if (busyOverlay) {
						busyOverlay.hidden = !on;
						// It covers the top of the dialog's body, which may be scrolled down to its button
						if (on) busyOverlay.parentElement.scrollTop = 0;
					}
					if (busyText && text) busyText.textContent = text;
				};
				const totalSlots = 1 + (rangeActive ? rangeExtra() : 0);
				setBusy(true, totalSlots > 1 ? pbT('action.savingProgress', { done: 0, total: totalSlots }) : pbT('action.saving'));
				let saved = false;
				try {
					const postUpdate = async (actionId, startTime) => {
						const body = new URLSearchParams();
						if (actionId) body.set('actionId', actionId);
						if (startTime) body.set('startTime', startTime);
						body.set('actionName', normalizedAction);
						body.set('actionDuration', split ? 'first_half' : 'full');
						if (split) body.set('otherAction', activeOther);
						const res = await fetch('?action=planning-update', {
							method: 'POST',
							headers: { 'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8' },
							body: body.toString()
						});
						return { res, data: await res.json() };
					};
					let { res, data } = await postUpdate(activeActionId, activeStartTime);
					if (rangeActive && res.ok && data && data.ok) {
						let done = 1;
						for (const target of rangeTargets.slice(0, rangeExtra())) {
							setBusy(true, pbT('action.savingProgress', { done, total: totalSlots }));
							done += 1;
							({ res, data } = await postUpdate(target.getAttribute('data-action-id') || '', target.getAttribute('data-start-time') || ''));
							if (!(res.ok && data && data.ok)) break;
						}
					}
					if (res.ok && data && data.ok) {
						saved = true;
						closeModal();
						persistChartScrollForReload();
						const reloadUrl = new URL(window.location.href);
						reloadUrl.searchParams.set('pbRefresh', String(Date.now()));
						window.location.replace(reloadUrl.toString());
						return;
					}
					if (data && data.error === 'unauthorized') {
						showLoginPanel();
						setStatus(pbT('action.sessionExpired'), true);
						return;
					}
					const errCode = (data && (data.error || data.statusCode || data.message)) ? ` (${data.error || data.statusCode || data.message})` : '';
					setStatus(pbT('action.saveFailed', { code: errCode }), true);
				} catch (_) {
					setStatus(pbT('action.saveFailed', { code: '' }), true);
				} finally {
					isSaving = false;
					if (!saved) setBusy(false);
					if (saveActionButton) saveActionButton.disabled = false;
					setSelectedAction(activeAction);
					setSelectedOther(activeOther);
					renderActionLabels();
				}
			}

			choiceButtons.forEach((btn) => {
				btn.addEventListener('click', async () => {
					const previousAction = activeAction;
					setSelectedAction((btn.getAttribute('data-action') || 'auto').toLowerCase());
					if (activeDuration !== 'full' || !hasActionChanges()) return;
					await saveActionSelection(activeAction);
					if (modal.classList.contains('open') && !isSaving) {
						setSelectedAction(previousAction);
					}
				});
			});

			otherChoiceButtons.forEach((btn) => {
				btn.addEventListener('click', () => {
					setSelectedOther((btn.getAttribute('data-action') || 'auto').toLowerCase());
				});
			});

			if (endSelect) {
				endSelect.addEventListener('change', () => {
					setSelectedAction(activeAction);
				});
			}

			durationButtons.forEach((btn) => {
				btn.addEventListener('click', () => {
					const nextDuration = btn.getAttribute('data-duration') || 'full';
					setSelectedDuration(nextDuration);
				});
			});

			if (saveActionButton) {
				saveActionButton.addEventListener('click', () => {
					saveActionSelection(activeAction);
				});
			}

			if (loginForm) {
				loginForm.addEventListener('submit', async (event) => {
					event.preventDefault();
					if (!loginPassword || !loginSubmit) return;

					const password = loginPassword.value.trim();
					if (!password) {
						setStatus(pbT('login.enterPassword'), true);
						return;
					}

					loginSubmit.disabled = true;
					setStatus(pbT('login.progress'), false);
					try {
						const body = new URLSearchParams();
						body.set('password', password);
						body.set('txtLogin', password);
						const loginUrl = new URL(window.location.href);
						loginUrl.pathname = loginUrl.pathname.replace(/\/+$/, '') || '/';
						loginUrl.search = '?action=planning-auth-login';
						const res = await fetch(loginUrl.toString(), {
							method: 'POST',
							headers: { 'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8' },
							body: body.toString()
						});
						const data = await res.json();
						if (res.ok && data && data.ok && data.authorized) {
							if (typeof window.powerBuddyApplyBatteryLinkTarget === 'function') {
								window.powerBuddyApplyBatteryLinkTarget(data.battery_link || '');
							}
							loginPassword.value = '';
							if (modalMode === 'control-login' && pendingControlCommand) {
								const commandToRun = pendingControlCommand;
								closeModal();
								if (commandToRun === 'pause') {
									const confirmed = await confirmPausePowerBuddyAction();
									if (!confirmed) {
										return;
									}
								}
								await executePowerBuddyControl(commandToRun);
								return;
							}
							showEditorPanel();
							setSelectedAction(currentAction);
							setStatus(pbT('action.hintLoginOk'), false);
						} else if (res.status === 401) {
							setStatus(pbT('login.wrongPassword'), true);
						} else {
							setStatus(pbT('login.failedRetry'), true);
						}
					} catch (_) {
						setStatus(pbT('login.errorRetry'), true);
					} finally {
						loginSubmit.disabled = false;
					}
				});
			}

			if (closeBtn) {
				closeBtn.addEventListener('click', closeModal);
			}

			if (chartRunToggle) {
				chartRunToggle.addEventListener('click', async () => {
					const command = (chartRunToggle.getAttribute('data-command') || 'pause').toLowerCase();
					await requestControl(command);
				});
			}

			if (chartStartBtn) {
				chartStartBtn.addEventListener('click', async () => {
					const command = (chartStartBtn.getAttribute('data-command') || 'start').toLowerCase();
					await requestControl(command);
				});
			}

			modal.addEventListener('click', (event) => {
				if (event.target === modal) {
					closeModal();
				}
			});

			setPowerBuddyPausedUi(isPowerBuddyPaused);

			document.addEventListener('keydown', (event) => {
				if (event.key === 'Escape' && modal.classList.contains('open')) {
					closeModal();
				}
			});
		})();

		(function () {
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
			const menuButton = document.getElementById('pbHeaderMenuButton');
			const menuPanel = document.getElementById('pbMenuPanel');
			const menuIcon = document.getElementById('pbHeaderMenuIcon');
			const logModal = document.getElementById('pbLogModal');
			const logOutput = document.getElementById('pbLogOutput');
			const logStatus = document.getElementById('pbLogStatus');
			const logClose = document.getElementById('pbLogModalClose');
			const logFilterButtons = Array.from(document.querySelectorAll('[data-log-filter]'));
			const logSearchInput = document.getElementById('pbLogSearch');
			const headerLoginModal = document.getElementById('pbHeaderLoginModal');
			const headerLoginForm = document.getElementById('pbHeaderLoginForm');
			const headerLoginPassword = document.getElementById('pbHeaderLoginPassword');
			const headerLoginSubmit = document.getElementById('pbHeaderLoginSubmit');
			const headerLoginStatus = document.getElementById('pbHeaderLoginStatus');
			const headerLoginClose = document.getElementById('pbHeaderLoginClose');
			const settingsModal = document.getElementById('pbSettingsModal');
			const settingsClose = document.getElementById('pbSettingsModalClose');
			const settingsStatus = document.getElementById('pbSettingsStatus');
			let settingsPageScrollY = null;
			if (settingsStatus) {
				// Auto-hide final status messages; progress messages stay until replaced.
				const persistentStatusKeys = ['settings.running', 'settings.runningAi', 'settings.claude.verifying'];
				let statusHideTimer = null;
				let statusClearing = false;
				new MutationObserver(() => {
					if (statusClearing) return;
					window.clearTimeout(statusHideTimer);
					settingsStatus.classList.remove('is-hiding');
					const text = settingsStatus.textContent || '';
					if (!text || persistentStatusKeys.some((key) => pbT(key) === text)) return;
					statusHideTimer = window.setTimeout(() => {
						settingsStatus.classList.add('is-hiding');
						statusHideTimer = window.setTimeout(() => {
							statusClearing = true;
							settingsStatus.textContent = '';
							settingsStatus.classList.remove('is-hiding');
							statusClearing = false;
						}, 300);
					}, 3500);
				}).observe(settingsStatus, { childList: true, characterData: true, subtree: true });
			}
			const settingsActions = Array.from(document.querySelectorAll('[data-settings-action]'));
			const dummyPricesToggle = document.getElementById('pbDummyPricesToggle');
			const priceFeesToggle = document.getElementById('pbPriceFeesToggle');
			const languageFlags = Array.from(document.querySelectorAll('.pb-language-flag'));
			const claudeForm = document.getElementById('pbClaudeForm');
			const claudeKeyInput = document.getElementById('pbClaudeKey');
			const claudeSaveButton = document.getElementById('pbClaudeSave');
			const claudeRemoveButton = document.getElementById('pbClaudeRemove');
			const claudeState = document.getElementById('pbClaudeState');
			const setActiveLanguageFlag = (code) => languageFlags.forEach((btn) => {
				const active = btn.getAttribute('data-language') === code;
				btn.classList.toggle('is-active', active);
				btn.setAttribute('aria-checked', active ? 'true' : 'false');
			});
			setActiveLanguageFlag({ da: 'DK', en: 'EN', de: 'DE' }[window.PB_LANG] || 'DK');
			let isAuthorized = false;
			const updateButton = document.getElementById('pbUpdateButton');
			const menuVersion = document.getElementById('pbMenuVersion');
			const updateOverlay = document.getElementById('pbUpdateOverlay');
			const updateOverlayText = document.getElementById('pbUpdateOverlayText');
			const runningVersion = menuVersion ? (menuVersion.getAttribute('data-version') || '') : '';
			let pendingUpdateVersion = '';
			let pendingReleaseUrl = '';
			let updateChecked = false;
			const updateConfirmModal = document.getElementById('pbUpdateConfirmModal');
			const updateConfirmTitle = document.getElementById('pbUpdateConfirmTitle');
			const updateConfirmText = document.getElementById('pbUpdateConfirmText');
			const updateConfirmIcon = document.getElementById('pbUpdateConfirmIcon');
			const updateConfirmVersions = document.getElementById('pbUpdateConfirmVersions');
			const updateConfirmFrom = document.getElementById('pbUpdateConfirmFrom');
			const updateConfirmTo = document.getElementById('pbUpdateConfirmTo');
			const updateConfirmNotes = document.getElementById('pbUpdateConfirmNotes');
			const updateConfirmClose = document.getElementById('pbUpdateConfirmClose');
			const updateConfirmCancel = document.getElementById('pbUpdateConfirmCancel');
			const updateConfirmContinue = document.getElementById('pbUpdateConfirmContinue');
			let updateDialogPending = null;

			function safeReleaseUrl(value) {
				try {
					const url = new URL(String(value || ''));
					return url.protocol === 'https:' && url.hostname === 'github.com' ? url.toString() : '';
				} catch (_) {
					return '';
				}
			}

			// Styled replacement for window.confirm/alert in the update flow.
			// options: { title, text, from, to, confirmLabel, showCancel, tone: 'update' | 'warning' }
			function showUpdateDialog(options) {
				const opts = options || {};
				const fallback = [opts.title, opts.text].filter(Boolean).join('\n\n');
				if (!updateConfirmModal || !updateConfirmTitle || !updateConfirmText || !updateConfirmContinue || !updateConfirmCancel || !updateConfirmClose) {
					if (opts.showCancel) return Promise.resolve(window.confirm(fallback));
					window.alert(fallback);
					return Promise.resolve(true);
				}
				if (updateDialogPending) return updateDialogPending;

				const warning = opts.tone === 'warning';
				updateConfirmModal.classList.toggle('is-warning', warning);
				updateConfirmTitle.textContent = opts.title || '';
				updateConfirmText.textContent = opts.text || '';
				updateConfirmContinue.textContent = opts.confirmLabel || pbT('common.close');
				updateConfirmCancel.hidden = !opts.showCancel;
				if (updateConfirmIcon) updateConfirmIcon.classList.toggle('is-warning', warning);
				const showVersions = !!(opts.from && opts.to);
				if (updateConfirmVersions) updateConfirmVersions.hidden = !showVersions;
				if (updateConfirmFrom) updateConfirmFrom.textContent = opts.from ? `v${opts.from}` : '';
				if (updateConfirmTo) updateConfirmTo.textContent = opts.to ? `v${opts.to}` : '';
				if (updateConfirmNotes) {
					const notesUrl = showVersions ? safeReleaseUrl(pendingReleaseUrl) : '';
					updateConfirmNotes.hidden = !notesUrl;
					updateConfirmNotes.href = notesUrl || '#';
				}

				const previousFocus = document.activeElement;
				updateConfirmModal.classList.add('open');
				updateConfirmModal.setAttribute('aria-hidden', 'false');
				document.body.style.overflow = 'hidden';
				document.body.classList.add('pb-modal-open');
				(opts.showCancel ? updateConfirmCancel : updateConfirmContinue).focus();

				updateDialogPending = new Promise((resolve) => {
					const finish = (result) => {
						updateConfirmClose.removeEventListener('click', onCancel);
						updateConfirmCancel.removeEventListener('click', onCancel);
						updateConfirmContinue.removeEventListener('click', onContinue);
						updateConfirmModal.removeEventListener('click', onBackdrop);
						document.removeEventListener('keydown', onKeydown);
						updateConfirmModal.classList.remove('open');
						updateConfirmModal.setAttribute('aria-hidden', 'true');
						document.body.style.overflow = '';
						document.body.classList.remove('pb-modal-open');
						updateDialogPending = null;
						if (previousFocus && typeof previousFocus.focus === 'function') previousFocus.focus();
						resolve(result);
					};
					const onCancel = () => finish(!opts.showCancel);
					const onContinue = () => finish(true);
					const onBackdrop = (event) => {
						if (event.target === updateConfirmModal) onCancel();
					};
					const onKeydown = (event) => {
						if (event.key === 'Escape') {
							event.preventDefault();
							onCancel();
						}
					};
					updateConfirmClose.addEventListener('click', onCancel);
					updateConfirmCancel.addEventListener('click', onCancel);
					updateConfirmContinue.addEventListener('click', onContinue);
					updateConfirmModal.addEventListener('click', onBackdrop);
					document.addEventListener('keydown', onKeydown);
				});
				return updateDialogPending;
			}

			function showUpdateProblem(kind, detail) {
				const failed = kind === 'failed';
				return showUpdateDialog({
					title: pbT(failed ? 'menu.updateFailedTitle' : 'menu.updateTimeoutTitle'),
					text: pbT(failed ? 'menu.updateFailed' : 'menu.updateTimeout') + (detail ? ` (${detail})` : ''),
					confirmLabel: pbT('common.close'),
					showCancel: false,
					tone: 'warning',
				});
			}

			function showUpdateOverlay(text) {
				if (updateOverlayText) updateOverlayText.textContent = text;
				if (updateOverlay) updateOverlay.hidden = false;
			}

			function renderUpdateButton(data) {
				pendingUpdateVersion = data && data.update_available ? String(data.latest || '') : '';
				pendingReleaseUrl = data && data.release_url ? String(data.release_url) : '';
				if (updateButton) {
					updateButton.hidden = !pendingUpdateVersion;
					updateButton.disabled = false;
					updateButton.textContent = pendingUpdateVersion
						? pbT('menu.update', { from: runningVersion, to: pendingUpdateVersion })
						: '';
					updateButton.title = data && data.state === 'failed' ? pbT('menu.updateFailed') : '';
				}
				if (menuButton) menuButton.classList.toggle('has-update', !!pendingUpdateVersion);
			}

			async function checkForUpdate(force, background) {
				if (!isAuthorized || (updateChecked && !force && !background)) return;
				updateChecked = true;
				try {
					renderUpdateButton(await postSettingsAction({ action: 'update-status', force: !!force }));
				} catch (_) {
					updateChecked = false;
				}
			}

			// Long-lived dashboards: keep the menu's update dot current without user action.
			// The server answers from its cache and only asks GitHub every couple of minutes.
			const recheckForUpdate = () => {
				if (!document.hidden && !pendingUpdateVersion) checkForUpdate(false, true);
			};
			if (typeof window.setInterval === 'function') window.setInterval(recheckForUpdate, 3 * 60 * 1000);
			document.addEventListener('visibilitychange', recheckForUpdate);

			async function waitForVersion(target) {
				const deadline = Date.now() + 10 * 60 * 1000;
				while (Date.now() < deadline) {
					await new Promise((resolve) => window.setTimeout(resolve, 4000));
					try {
						const data = await postSettingsAction({ action: 'update-status' });
						if (data.current === target) return 'done';
						if (data.state === 'failed') return 'failed';
					} catch (_) {
						// The service is restarting; keep polling.
					}
				}
				return 'timeout';
			}

			async function installUpdate() {
				const target = pendingUpdateVersion;
				if (!target) return;
				closeMenuPanel();
				const confirmed = await showUpdateDialog({
					title: pbT('menu.updateTitle'),
					text: pbT('menu.updateConfirm', { from: runningVersion, to: target }),
					from: runningVersion,
					to: target,
					confirmLabel: pbT('menu.updateNow'),
					showCancel: true,
					tone: 'update',
				});
				if (!confirmed) return;
				if (updateButton) updateButton.disabled = true;
				showUpdateOverlay(pbT('menu.updating', { from: runningVersion, to: target }));
				try {
					await postSettingsAction({ action: 'update-install', version: target });
				} catch (error) {
					if (updateOverlay) updateOverlay.hidden = true;
					if (updateButton) updateButton.disabled = false;
					await showUpdateProblem('failed', error && error.message ? error.message : '');
					return;
				}
				const result = await waitForVersion(target);
				if (result === 'done') {
					showUpdateOverlay(pbT('menu.updateDone', { version: target }));
					window.setTimeout(() => window.location.reload(), 1200);
					return;
				}
				if (updateOverlay) updateOverlay.hidden = true;
				if (updateButton) updateButton.disabled = false;
				await showUpdateProblem(result === 'failed' ? 'failed' : 'timeout');
			}

			if (updateButton) updateButton.addEventListener('click', installUpdate);

			function setMenuState(authorized) {
				isAuthorized = !!authorized;
				if (isAuthorized) checkForUpdate(false);
				if (!menuButton) return;
				menuButton.classList.toggle('is-locked', !isAuthorized);
				menuButton.setAttribute('aria-label', pbT(isAuthorized ? 'menu.title' : 'menu.login'));
				if (!menuIcon) return;
				if (isAuthorized) {
					menuIcon.innerHTML = '<span class="pb-menu-button-lines"><span></span><span></span><span></span></span>';
				} else {
					menuIcon.innerHTML = '<svg class="pb-menu-lock-icon" viewBox="0 0 24 24"><use href="#pb-i-lock"></use></svg>';
				}
			}

			function closeMenuPanel() {
				if (!menuPanel) return;
				menuPanel.classList.remove('open');
				menuPanel.setAttribute('aria-hidden', 'true');
				if (menuButton) {
					menuButton.setAttribute('aria-expanded', 'false');
				}
			}

			function openMenuPanel() {
				if (!menuPanel || !isAuthorized) return;
				checkForUpdate(true);
				menuPanel.classList.add('open');
				menuPanel.setAttribute('aria-hidden', 'false');
				if (menuButton) {
					menuButton.setAttribute('aria-expanded', 'true');
				}
			}

			function openLoginModal() {
				if (!headerLoginModal) return;
				headerLoginModal.classList.add('open');
				headerLoginModal.setAttribute('aria-hidden', 'false');
				document.body.classList.add('pb-modal-open');
				if (headerLoginPassword) {
					window.setTimeout(() => {
						headerLoginPassword.focus();
						headerLoginPassword.select();
					}, 0);
				}
			}

			function closeLoginModal() {
				if (!headerLoginModal) return;
				headerLoginModal.classList.remove('open');
				headerLoginModal.setAttribute('aria-hidden', 'true');
				if (!document.querySelector('.pb-log-modal.open, .pb-action-modal.open')) {
					document.body.classList.remove('pb-modal-open');
				}
				if (headerLoginStatus) {
					headerLoginStatus.textContent = '';
				}
				if (headerLoginPassword) {
					headerLoginPassword.value = '';
				}
			}

			function openSettingsModal() {
				if (!settingsModal) return;
				if (settingsPageScrollY === null) {
					settingsPageScrollY = window.scrollY;
					document.body.style.setProperty('--pb-settings-page-offset', `${-settingsPageScrollY}px`);
					document.body.classList.add('pb-settings-scroll-lock');
				}
				settingsModal.classList.add('open');
				settingsModal.setAttribute('aria-hidden', 'false');
				document.body.classList.add('pb-modal-open');
				if (settingsStatus) settingsStatus.textContent = '';
				loadDummyPriceSetting();
				loadPriceFeesSetting();
				loadLanguageSetting();
				loadClaudeSetting();
			}

			function settingsActionUrl() {
				const currentUrl = new URL(window.location.href);
				const basePath = currentUrl.pathname.replace(/\/+$/, '') || '/';
				return new URL('settings/action', `${currentUrl.origin}${basePath}/`);
			}

			async function postSettingsAction(payload) {
				const res = await fetch(settingsActionUrl().toString(), {
					method: 'POST',
					headers: { 'Content-Type': 'application/json' },
					body: JSON.stringify(payload),
				});
				const data = await res.json().catch(() => null);
				if (!res.ok || !data || !data.ok) {
					const detail = data && (data.detail || data.error);
					throw new Error(detail || (res.status === 401 ? 'unauthorized' : 'settings_failed'));
				}
				return data;
			}

			async function loadDummyPriceSetting() {
				if (!dummyPricesToggle || !isAuthorized) return;
				dummyPricesToggle.disabled = true;
				try {
					const data = await postSettingsAction({ action: 'dummy-prices-status' });
					dummyPricesToggle.checked = Boolean(data.enabled);
				} catch (error) {
					if (settingsStatus) settingsStatus.textContent = error && error.message === 'unauthorized'
						? pbT('common.sessionExpired')
						: pbT('settings.loadFailed', { error: error && error.message ? error.message : pbT('common.unknownError') });
				} finally {
					dummyPricesToggle.disabled = false;
				}
			}

			async function loadPriceFeesSetting() {
				if (!priceFeesToggle || !isAuthorized) return;
				priceFeesToggle.disabled = true;
				try {
					const data = await postSettingsAction({ action: 'price-fees-status' });
					priceFeesToggle.checked = Boolean(data.enabled);
				} catch (error) {
					if (settingsStatus) settingsStatus.textContent = error && error.message === 'unauthorized'
						? pbT('common.sessionExpired')
						: pbT('settings.loadFailed', { error: error && error.message ? error.message : pbT('common.unknownError') });
				} finally {
					priceFeesToggle.disabled = false;
				}
			}

			function renderClaudeState(data) {
				const configured = Boolean(data && data.configured);
				if (claudeState) {
					claudeState.textContent = configured
						? pbT('settings.claude.active', { model: String((data && data.model) || '') })
						: pbT('settings.claude.inactive');
					claudeState.classList.toggle('is-active', configured);
				}
				if (claudeRemoveButton) claudeRemoveButton.hidden = !configured;
				if (claudeKeyInput) {
					claudeKeyInput.placeholder = configured
						? pbT('settings.claude.placeholderReplace')
						: pbT('settings.claude.placeholder');
				}
			}

			async function loadClaudeSetting() {
				if (!claudeForm || !isAuthorized) return;
				try {
					renderClaudeState(await postSettingsAction({ action: 'claude-status' }));
				} catch (_) {
					// Keep the default state when status lookup fails.
				}
			}

			function settingsErrorText(error) {
				if (error && error.message === 'unauthorized') return pbT('common.sessionExpired');
				if (error && error.message === 'invalid_api_key') return pbT('settings.claude.invalid');
				return pbT('settings.saveFailed', { error: error && error.message ? error.message : pbT('common.unknownError') });
			}

			async function saveClaudeKey(apiKey) {
				if (!isAuthorized) return;
				const controls = [claudeKeyInput, claudeSaveButton, claudeRemoveButton].filter(Boolean);
				controls.forEach((item) => { item.disabled = true; });
				if (settingsStatus) settingsStatus.textContent = apiKey ? pbT('settings.claude.verifying') : '';
				try {
					const data = await postSettingsAction({ action: 'set-claude-key', api_key: apiKey });
					renderClaudeState(data);
					if (claudeKeyInput) claudeKeyInput.value = '';
					if (settingsStatus) {
						if (!apiKey) settingsStatus.textContent = pbT('settings.claude.removed');
						else if (data.verified !== true) settingsStatus.textContent = pbT('settings.claude.savedUnverified');
						else if (data.model_available === false) settingsStatus.textContent = pbT('settings.claude.modelMissing', { model: String(data.model || '') });
						else settingsStatus.textContent = pbT('settings.claude.saved');
					}
				} catch (error) {
					if (settingsStatus) settingsStatus.textContent = settingsErrorText(error);
				} finally {
					controls.forEach((item) => { item.disabled = false; });
				}
			}

			function describePlanResult(data) {
				const ai = data && data.ai;
				if (!ai || !ai.enabled || !ai.days) return pbT('settings.done');
				if (ai.accepted === ai.days) return pbT('settings.doneAi', { accepted: ai.accepted });
				return pbT('settings.doneAiPartial', { accepted: ai.accepted, total: ai.days });
			}

			async function loadLanguageSetting() {
				if (!languageFlags.length || !isAuthorized) return;
				try {
					const data = await postSettingsAction({ action: 'language-status' });
					setActiveLanguageFlag(String(data.language || 'DK'));
				} catch (_) {
					// Keep the server-rendered selection when status lookup fails.
				}
			}

			function closeSettingsModal() {
				if (!settingsModal) return;
				settingsModal.classList.remove('open');
				settingsModal.setAttribute('aria-hidden', 'true');
				if (!document.querySelector('.pb-log-modal.open, .pb-action-modal.open')) {
					document.body.classList.remove('pb-modal-open');
				}
				if (settingsPageScrollY !== null) {
					document.body.classList.remove('pb-settings-scroll-lock');
					document.body.style.removeProperty('--pb-settings-page-offset');
					window.scrollTo(0, settingsPageScrollY);
					settingsPageScrollY = null;
				}
			}

			let activeLogFilter = 'all';

			function cleanLogLines(lines) {
				return (Array.isArray(lines) ? lines : []).filter((line) => {
					if (!String(line || '').trim()) return false;
					const parsed = parseLogLine(line);
					return !parsed || normalizeLogLevel(parsed.level) !== 'debug';
				});
			}

			function normalizeLogLevel(levelName) {
				const value = String(levelName || '').trim().toLowerCase();
				if (!value) return 'info';
				if (value === 'warn') return 'warning';
				if (value === 'crit' || value === 'critical') return 'error';
				if (value === 'err') return 'error';
				if (value === 'info') return 'info';
				if (value === 'debug') return 'debug';
				if (value === 'warning') return 'warning';
				if (value === 'error') return 'error';
				return 'info';
			}

			function formatDisplayTimestamp(rawTimestamp) {
				if (!rawTimestamp) return '—';
				const isoMatch = String(rawTimestamp).match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2})(?:[.,](\d+))?)?/);
				if (isoMatch) {
					return `${isoMatch[3]}-${isoMatch[2]}-${isoMatch[1]} ${isoMatch[4]}:${isoMatch[5]}`;
				}
				const legacyMatch = String(rawTimestamp).match(/^(\d{4})-(\d{2})-(\d{2})\s+(\d{2}):(\d{2}):(\d{2})/);
				if (legacyMatch) {
					return `${legacyMatch[3]}-${legacyMatch[2]}-${legacyMatch[1]} ${legacyMatch[4]}:${legacyMatch[5]}`;
				}
				return String(rawTimestamp).replace(',', ' ').replace('T', ' ');
			}

			function parseLogLine(rawLine) {
				const line = String(rawLine || '').trimEnd();
				if (!line) {
					return null;
				}

				const match = line.match(/^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})\s+(\w+)\s+(.*)$/i);
				if (match) {
					return {
						timestamp: match[1],
						level: normalizeLogLevel(match[2]),
						message: match[3].trim(),
					};
				}

				const fallbackMatch = line.match(/^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)\s+(\w+)\s+(.*)$/i);
				if (fallbackMatch) {
					return {
						timestamp: fallbackMatch[1],
						level: normalizeLogLevel(fallbackMatch[2]),
						message: fallbackMatch[3].trim(),
					};
				}

				const fallbackText = line.match(/^(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2}:\d{2})\s+(\w+)\s+(.*)$/i);
				if (fallbackText) {
					return {
						timestamp: `${fallbackText[1]} ${fallbackText[2]}`,
						level: normalizeLogLevel(fallbackText[3]),
						message: fallbackText[4].trim(),
					};
				}

				return {
					timestamp: '',
					level: 'info',
					message: line,
				};
			}

			function renderLogRows(lines) {
				if (!logOutput) return;
				const entries = cleanLogLines(lines);
				logOutput.innerHTML = '';
				if (!entries.length) {
					logOutput.innerHTML = '<div class="pb-log-line"><div class="pb-log-message">' + pbT('log.noMatch') + '</div></div>';
					return;
				}

				entries.forEach((entry) => {
					const row = document.createElement('div');
					row.className = 'pb-log-line';
					const parsed = parseLogLine(entry);
					const levelName = normalizeLogLevel((parsed && parsed.level) || 'info');
					const levelClass = levelName === 'error' ? 'error' : levelName === 'warning' ? 'warning' : levelName === 'debug' ? 'debug' : 'info';
					row.classList.add(`is-${levelClass}`);

					const meta = document.createElement('div');
					meta.className = 'pb-log-meta';

					const ts = document.createElement('div');
					ts.className = 'pb-log-ts';
					ts.textContent = formatDisplayTimestamp(parsed && parsed.timestamp ? parsed.timestamp : '');

					const badge = document.createElement('div');
					badge.className = `pb-log-level ${levelClass}`;
					badge.textContent = levelName;

					const message = document.createElement('div');
					message.className = 'pb-log-message';
					message.textContent = parsed ? parsed.message : String(entry);

					meta.append(ts, badge);
					row.append(meta, message);
					logOutput.appendChild(row);
				});
			}

			function setLogFilter(nextFilter) {
				activeLogFilter = nextFilter || 'all';
				const rawLines = cleanLogLines(String(logOutput && logOutput.dataset.rawText || '').split(/\n/));
				const query = (logSearchInput ? logSearchInput.value.trim().toLowerCase() : '');
				const matchingLines = rawLines.filter((line) => !query || String(line).toLowerCase().includes(query));
				const counts = { all: matchingLines.length, error: 0, warning: 0, info: 0, debug: 0 };
				matchingLines.forEach((line) => {
					const level = normalizeLogLevel((parseLogLine(line) || {}).level);
					if (Object.prototype.hasOwnProperty.call(counts, level)) counts[level] += 1;
				});
				if (activeLogFilter !== 'all' && counts[activeLogFilter] === 0) activeLogFilter = 'all';
				logFilterButtons.forEach((button) => {
					const filter = button.getAttribute('data-log-filter') || 'all';
					const visible = counts[filter] > 0;
					button.hidden = !visible;
					button.setAttribute('aria-hidden', visible ? 'false' : 'true');
					const matches = filter === activeLogFilter;
					button.classList.toggle('is-active', matches);
					button.setAttribute('aria-pressed', matches ? 'true' : 'false');
				});
				if (logOutput && rawLines.length) {
					const filtered = rawLines.filter((line) => {
						if (query && !String(line).toLowerCase().includes(query)) return false;
						const parsed = parseLogLine(line);
						const normalized = normalizeLogLevel(parsed ? parsed.level : 'info');
						return activeLogFilter === 'all' || normalized === activeLogFilter;
					});
					renderLogRows(filtered.slice().reverse());
				}
			}

			function setLogUnavailableState(message = pbT('log.unavailable')) {
				if (logOutput) {
					logOutput.dataset.rawText = '';
					logOutput.innerHTML = '';
					const messageNode = document.createElement('div');
					messageNode.className = 'pb-log-message';
					messageNode.textContent = message;
					logOutput.appendChild(messageNode);
				}
				logFilterButtons.forEach((button) => {
					button.hidden = true;
					button.setAttribute('aria-hidden', 'true');
				});
				if (logStatus) {
					logStatus.textContent = pbT('log.statusLoginRequired');
				}
			}

			async function openLogModal() {
				if (!logModal) return;
				logModal.classList.add('open');
				logModal.setAttribute('aria-hidden', 'false');
				document.body.classList.add('pb-modal-open');
				if (logStatus) {
					logStatus.textContent = pbT('log.checking');
				}
				if (logOutput) {
					logOutput.textContent = pbT('log.checking');
				}

				const authOk = await refreshAuthState();
				if (!authOk) {
					setLogUnavailableState();
					return;
				}

				if (logStatus) {
					logStatus.textContent = pbT('log.loading');
				}
				if (logOutput) {
					logOutput.textContent = pbT('log.loading');
				}

				try {
					const currentUrl = new URL(window.location.href);
					const basePath = currentUrl.pathname.replace(/\/+$/, '') || '/';
					const logUrl = new URL('dashboard/logs', `${currentUrl.origin}${basePath}/`);
					logUrl.searchParams.set('lines', '250');
					logUrl.searchParams.set('ts', String(Date.now()));
					const res = await fetch(logUrl.toString(), { cache: 'no-store' });
					if (!res.ok) {
						throw new Error('unauthorized');
					}
					const data = await res.json();
					const lines = Array.isArray(data && data.lines) ? data.lines : [];
					const rawText = cleanLogLines(lines).join('');
					if (logOutput) {
						logOutput.dataset.rawText = rawText;
						const rows = rawText ? rawText.split(/\n/).filter((entry) => entry.trim()) : [];
						renderLogRows(rows.slice().reverse());
						if (!rows.length) {
							logOutput.textContent = pbT('log.empty');
						}
					}
					if (logStatus) logStatus.textContent = data && data.path ? pbT('log.file', { path: data.path }) : pbT('log.loaded');
					setLogFilter(activeLogFilter);
				} catch (_) {
					setLogUnavailableState();
				}
			}

			function closeLogModal() {
				if (!logModal) return;
				logModal.classList.remove('open');
				logModal.setAttribute('aria-hidden', 'true');
				if (!document.querySelector('.pb-log-modal.open, .pb-action-modal.open')) {
					document.body.classList.remove('pb-modal-open');
				}
			}

			async function refreshAuthState() {
				try {
					const res = await fetch('?action=planning-auth-status', { cache: 'no-store' });
					if (!res.ok) {
						setMenuState(false);
						return false;
					}
					const data = await res.json();
					const authorized = Boolean(data && data.authorized);
					setMenuState(authorized);
					return authorized;
				} catch (_) {
					setMenuState(false);
					return false;
				}
			}

			if (menuButton) {
				menuButton.addEventListener('click', async () => {
					if (!isAuthorized) {
						openLoginModal();
						return;
					}
					if (menuPanel && menuPanel.classList.contains('open')) {
						closeMenuPanel();
					} else {
						openMenuPanel();
					}
				});
			}

			// Close the menu on a press anywhere outside it. pointerdown, not click: iOS Safari
			// does not send clicks on plain page elements to the document.
			document.addEventListener('pointerdown', (event) => {
				if (!menuPanel || !menuPanel.classList.contains('open')) return;
				const target = event.target;
				if (menuPanel.contains(target) || (menuButton && menuButton.contains(target))) return;
				closeMenuPanel();
			});

			// Escape closes the log, settings or login dialog, unless a dialog opened over it handles it
			document.addEventListener('keydown', (event) => {
				if (event.key !== 'Escape' || document.querySelectorAll('.pb-action-modal.open').length) return;
				const open = [[settingsModal, closeSettingsModal], [logModal, closeLogModal], [headerLoginModal, closeLoginModal]]
					.find(([modal]) => modal && modal.classList.contains('open'));
				if (open) open[1]();
			});

			document.addEventListener('keydown', (event) => {
				if (event.key !== 'Escape' || !menuPanel || !menuPanel.classList.contains('open')) return;
				closeMenuPanel();
				if (menuButton) menuButton.focus();
			});

			logFilterButtons.forEach((button) => {
				button.addEventListener('click', () => {
					setLogFilter(button.getAttribute('data-log-filter') || 'all');
				});
			});

			if (logSearchInput) {
				logSearchInput.addEventListener('input', () => {
					if (logOutput && logOutput.dataset.rawText) {
						setLogFilter(activeLogFilter);
					}
				});
			}

			settingsActions.forEach((button) => {
				button.addEventListener('click', async () => {
					const action = button.getAttribute('data-settings-action') || '';
					if (!action || !isAuthorized) return;
					settingsActions.forEach((item) => { item.disabled = true; });
					const usesAi = claudeState && claudeState.classList.contains('is-active');
					if (settingsStatus) settingsStatus.textContent = pbT(usesAi ? 'settings.runningAi' : 'settings.running');
					try {
						const data = await postSettingsAction({ action });
						const message = describePlanResult(data);
						if (settingsStatus) settingsStatus.textContent = message;
						window.setTimeout(() => window.location.reload(), message === pbT('settings.done') ? 250 : 2500);
					} catch (error) {
						if (settingsStatus) {
							settingsStatus.textContent = error && error.message === 'unauthorized'
								? pbT('common.sessionExpired')
								: pbT('settings.failed');
						}
						settingsActions.forEach((item) => { item.disabled = false; });
					}
				});
			});

			languageFlags.forEach((btn) => {
				btn.addEventListener('click', async () => {
					if (!isAuthorized || btn.classList.contains('is-active')) return;
					languageFlags.forEach((b) => { b.disabled = true; });
					try {
						await postSettingsAction({ action: 'set-language', language: btn.getAttribute('data-language') });
						window.location.reload();
					} catch (error) {
						languageFlags.forEach((b) => { b.disabled = false; });
						if (settingsStatus) settingsStatus.textContent = error && error.message === 'unauthorized'
							? pbT('common.sessionExpired')
							: pbT('settings.saveFailed', { error: error && error.message ? error.message : pbT('common.unknownError') });
					}
				});
			});

			if (claudeForm) {
				claudeForm.addEventListener('submit', (event) => {
					event.preventDefault();
					const apiKey = claudeKeyInput ? claudeKeyInput.value.trim() : '';
					if (!apiKey) {
						if (claudeKeyInput) claudeKeyInput.focus();
						return;
					}
					saveClaudeKey(apiKey);
				});
			}
			if (claudeRemoveButton) {
				claudeRemoveButton.addEventListener('click', () => {
					if (window.confirm(pbT('settings.claude.removeConfirm'))) saveClaudeKey('');
				});
			}

			if (priceFeesToggle) {
				priceFeesToggle.addEventListener('change', async () => {
					if (!isAuthorized) return;
					const enabled = priceFeesToggle.checked;
					priceFeesToggle.disabled = true;
					try {
						const data = await postSettingsAction({ action: 'set-price-fees', enabled });
						priceFeesToggle.checked = Boolean(data.enabled);
						if (settingsStatus) settingsStatus.textContent = '';
						// The chart is rendered on the server: reload to show the chosen prices.
						window.setTimeout(() => window.location.reload(), 250);
					} catch (error) {
						priceFeesToggle.checked = !enabled;
						priceFeesToggle.disabled = false;
						if (settingsStatus) settingsStatus.textContent = error && error.message === 'unauthorized'
							? pbT('common.sessionExpired')
							: pbT('settings.saveFailed', { error: error && error.message ? error.message : pbT('common.unknownError') });
					}
				});
			}

			if (dummyPricesToggle) {
				dummyPricesToggle.addEventListener('change', async () => {
					if (!isAuthorized) return;
					const enabled = dummyPricesToggle.checked;
					dummyPricesToggle.disabled = true;
					try {
						const data = await postSettingsAction({ action: 'set-dummy-prices', enabled });
						dummyPricesToggle.checked = Boolean(data.enabled);
						if (settingsStatus) settingsStatus.textContent = '';
					} catch (error) {
						dummyPricesToggle.checked = !enabled;
						if (settingsStatus) settingsStatus.textContent = error && error.message === 'unauthorized'
							? pbT('common.sessionExpired')
							: pbT('settings.saveFailed', { error: error && error.message ? error.message : pbT('common.unknownError') });
					} finally {
						dummyPricesToggle.disabled = false;
					}
				});
			}

			Array.from(document.querySelectorAll('[data-menu-action]')).forEach((item) => {
				item.addEventListener('click', () => {
					const action = item.getAttribute('data-menu-action');
					closeMenuPanel();
					if (action === 'stats') {
						const mode = new URLSearchParams(window.location.search).get('pbMode');
						const embedded = mode === 'embed' || mode === 'compact';
						window.location.href = `/powerbuddy/stats${embedded ? `?pbMode=${mode}` : ''}`;
					}
					if (action === 'logs') {
						openLogModal();
					}
					if (action === 'settings') {
						openSettingsModal();
					}
				});
			});

			if (logClose) {
				logClose.addEventListener('click', closeLogModal);
			}
			if (settingsClose) settingsClose.addEventListener('click', closeSettingsModal);
			if (headerLoginClose) {
				headerLoginClose.addEventListener('click', closeLoginModal);
			}
			if (headerLoginModal) {
				headerLoginModal.addEventListener('click', (event) => {
					if (event.target === headerLoginModal) closeLoginModal();
				});
			}
			if (headerLoginForm) {
				headerLoginForm.addEventListener('submit', async (event) => {
					event.preventDefault();
					if (!headerLoginPassword || !headerLoginSubmit) return;
					const password = headerLoginPassword.value.trim();
					if (!password) {
						if (headerLoginStatus) headerLoginStatus.textContent = pbT('login.enterPassword');
						return;
					}
					headerLoginSubmit.disabled = true;
					if (headerLoginStatus) headerLoginStatus.textContent = pbT('login.progress');
					const body = new URLSearchParams();
					body.set('password', password);
					body.set('txtLogin', password);
					try {
						const loginUrl = new URL(window.location.href);
						loginUrl.pathname = loginUrl.pathname.replace(/\/+$/, '') || '/';
						loginUrl.search = '?action=planning-auth-login';
						const res = await fetch(loginUrl.toString(), {
							method: 'POST',
							headers: { 'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8' },
							body: body.toString()
						});
						const data = await res.json();
						if (res.ok && data && data.ok && data.authorized) {
							setMenuState(true);
							closeLoginModal();
							openMenuPanel();
							return;
						}
						if (headerLoginStatus) {
							headerLoginStatus.textContent = res.status === 401
								? pbT('login.wrongPassword')
								: pbT('login.failedRetry');
						}
					} catch (_) {
						if (headerLoginStatus) headerLoginStatus.textContent = pbT('login.errorRetry');
					} finally {
						headerLoginSubmit.disabled = false;
					}
				});
			}

			refreshAuthState();
		})();

		(function () {
			if (!('ontouchstart' in window) || !window.matchMedia('(pointer: coarse)').matches) {
				return;
			}

			const pullThresholdPx = 90;
			const indicatorMaxTravelPx = 72;
			const indicator = document.getElementById('pullRefreshIndicator');
			const indicatorText = document.getElementById('pullRefreshText');
			let isPullingFromTop = false;
			let pullRefreshBlocked = false;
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
				if (deltaY <= 0) {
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
					window.setTimeout(() => {
						window.location.reload();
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

		(function () {
			const logoRefresh = document.getElementById('logoRefresh');
			if (!logoRefresh) return;

			const refreshPage = () => {
				window.location.reload();
			};

			logoRefresh.addEventListener('click', refreshPage);
			logoRefresh.addEventListener('keydown', (event) => {
				if (event.key === 'Enter' || event.key === ' ') {
					event.preventDefault();
					refreshPage();
				}
			});
		})();

		(function () {
			const round1 = (n) => Math.round(n * 10) / 10;
			const toDa = (n) => pbDecimal(round1(n).toFixed(1));
			// Formatér watt: under 1000 W vises som "XXX W", ellers "X,Y kW"
			const formatPower = (w) => {
				const absW = Math.abs(w);
				if (absW < 1000) return `${Math.round(absW)} W`;
				return `${toDa(absW / 1000)} kW`;
			};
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
				if (typeof window.powerBuddyUpdateCharger === 'function') window.powerBuddyUpdateCharger(data);
			}

			bindBatteryToggle(document.getElementById('pbBatteryStat'));
			bindBatteryToggle(document.getElementById('pbBatteryValue'));
			bindBatteryToggle(document.getElementById('pbBatteryMeta'));
			bindBatteryToggle(document.getElementById('pbBatteryBadge'));
			bindBatteryToggle(document.getElementById('pbBatteryBadgeSoc'));
			bindBatteryToggle(document.getElementById('pbBatteryBadgeFlow'));

			async function refreshRealtime() {
				try {
					const res = await fetch('?action=inverter-realtime', { cache: 'no-store' });
					if (!res.ok) return;
					const data = await res.json();
					if (!data || data.ok === false) return;
					updateHeroRealtime(data);
				} catch (_) {
					// Keep existing UI values on transient network errors.
				}
			}

			refreshRealtime();
			setInterval(refreshRealtime, 5000);
		})();

		(function () {
			const batteryStat = document.getElementById('pbBatteryStat');
			if (!batteryStat) return;
			const triggers = [
				document.getElementById('pbBatteryLinkDesktop'),
				document.getElementById('pbBatteryLinkMobile')
			].filter(Boolean);
			if (!triggers.length) return;
			let url = '';

			function applyBatteryLinkTarget(nextLink) {
				const link = String(nextLink || '')
					.replace(/"/g, '')
					.trim();
				url = /^https?:\/\//i.test(link) ? link : '';

				if (!url) {
					triggers.forEach(function (trigger) {
						trigger.style.cursor = 'default';
						trigger.removeAttribute('role');
						trigger.removeAttribute('tabindex');
						trigger.removeAttribute('title');
					});
					return;
				}

				triggers.forEach(function (trigger) {
					trigger.style.cursor = 'pointer';
					trigger.setAttribute('role', 'button');
					trigger.setAttribute('tabindex', '0');
					trigger.setAttribute('title', pbT('battery.openOverview'));
				});
			}

			window.powerBuddyApplyBatteryLinkTarget = function (nextLink) {
				batteryStat.setAttribute('data-battery-link', String(nextLink || ''));
				applyBatteryLinkTarget(nextLink);
			};

			applyBatteryLinkTarget(batteryStat.getAttribute('data-battery-link') || '');

			(async function refreshBatteryLinkFromAuthStatus() {
				try {
					const res = await fetch('?action=planning-auth-status', { cache: 'no-store' });
					if (!res.ok) return;
					const data = await res.json();
					if (!data || !data.authorized) return;
					if (typeof window.powerBuddyApplyBatteryLinkTarget === 'function') {
						window.powerBuddyApplyBatteryLinkTarget(data.battery_link || '');
					}
				} catch (_) {
					// Keep existing target if auth status cannot be fetched.
				}
			})();

			triggers.forEach(function (trigger) {
				trigger.addEventListener('click', function (event) {
					if (!url) return;
					event.preventDefault();
					event.stopPropagation();
					window.open(url, '_blank', 'noopener,noreferrer');
				});
				trigger.addEventListener('keydown', function (event) {
					if (!url) return;
					if (event.key === 'Enter' || event.key === ' ') {
						event.preventDefault();
						event.stopPropagation();
						window.open(url, '_blank', 'noopener,noreferrer');
					}
				});
			});
		})();

		(function () {
			const card = document.getElementById('pbCharger');
			const modal = document.getElementById('pbChargerModal');
			const form = document.getElementById('pbChargerForm');
			const setupForm = document.getElementById('pbChargerSetupForm');
			const el = (id) => document.getElementById(id);
			// Below this width the card has its own buttons; at or above it the whole card opens the dialog
			const wide = window.matchMedia('(min-width: 901px) and (max-width: 1199px)');
			const choice = { when: 'now', mode: 'standard', chip: 0, maxPrice: 2, maxTouched: false, repeat: false, days: new Set(), ready: 0, kwh: 30, battery: 'save', batteryLimit: 50, batteryTouched: false, limitTouched: false };
			// What the server says about the choices: the hours a plan to be ready by a time charges in, and the battery advice
			let preview = null;
			let previewKey = '';
			let previewTimer = null;
			let batteryControl = false;
			let batteryMin = 5;
			// The hours that can be chosen, from this one to the end of tomorrow, and the first and last one chosen
			const hours = [];
			let pick = { start: null, end: null };
			const chipNames = new Map();
			let chipNamesAsked = false;
			let lastData = null;
			let chargeKw = 11;
			const simulated = new URLSearchParams(window.location.search).get('simulate');
			let hasPassword = false;

			async function post(payload) {
				const base = window.location.pathname.replace(/\/+$/, '') || '';
				const res = await fetch(`${base}/settings/action`, {
					method: 'POST',
					headers: { 'Content-Type': 'application/json' },
					body: JSON.stringify(payload),
				});
				const data = await res.json().catch(() => null);
				if (!res.ok || !data || !data.ok) {
					throw new Error(res.status === 401 ? 'unauthorized' : String((data && data.detail) || res.status));
				}
				return data;
			}

			function errorText(error) {
				const code = error && error.message ? error.message : '';
				if (code === 'unauthorized') return pbT('common.sessionExpired');
				const key = `charger.error.${code}`;
				const text = pbT(key);
				return text === key ? pbT('charger.error.failed', { error: code || pbT('common.unknownError') }) : text;
			}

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

			const pad = (value) => String(value).padStart(2, '0');

			function localText(date) {
				return `${isoDay(date)}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
			}

			function hourAfter(date) {
				return new Date(date.getFullYear(), date.getMonth(), date.getDate(), date.getHours() + 1);
			}

			// The hours from this one to the end of tomorrow, each with its price and category from the chart
			function buildHours() {
				const prices = new Map();
				document.querySelectorAll('#priceChart .bar-wrapper:not(.is-dummy)').forEach((bar) => {
					const match = /^(\d{4}-\d{2}-\d{2})T(\d{2})/.exec(bar.getAttribute('data-start-time') || '');
					const price = Number(bar.getAttribute('data-price')) / 100;
					if (!match || !Number.isFinite(price)) return;
					const key = `${match[1]}T${match[2]}`;
					if (!prices.has(key)) prices.set(key, { category: bar.getAttribute('data-category') || '', values: [] });
					prices.get(key).values.push(price);
				});
				const now = new Date();
				const count = 48 - now.getHours();
				hours.length = 0;
				for (let i = 0; i < count; i += 1) {
					const date = new Date(now.getFullYear(), now.getMonth(), now.getDate(), now.getHours() + i);
					const slot = prices.get(`${isoDay(date)}T${pad(date.getHours())}`);
					hours.push({
						date,
						category: slot ? slot.category : '',
						price: slot ? slot.values.reduce((sum, value) => sum + value, 0) / slot.values.length : null,
					});
				}
			}

			function hourIndex(date) {
				const hour = new Date(date.getFullYear(), date.getMonth(), date.getDate(), date.getHours()).getTime();
				return hours.findIndex((item) => item.date.getTime() === hour);
			}

			// The plan's hours, or else the coming night from 00 to 06
			function pickFrom(data) {
				let start = -1;
				let end = -1;
				if (data.charger_control === 'scheduled' && data.charger_start_epoch) {
					start = Math.max(0, hourIndex(new Date(data.charger_start_epoch * 1000)));
					end = hourIndex(new Date(data.charger_end_epoch * 1000 - 60000));
				}
				if (end < 0 || end < start) {
					start = hours.findIndex((hour) => hour.date.getHours() === 0);
					end = Math.min(hours.length - 1, start + 5);
				}
				pick = { start, end };
			}

			// A small price chart: one bar per hour, as high as its price, with the day's name where it starts
			function renderHours() {
				const strip = el('pbChargerHours');
				const days = el('pbChargerDays');
				const axis = el('pbChargerAxis');
				strip.textContent = '';
				days.textContent = '';
				axis.textContent = '';
				const top = Math.max(0.01, ...hours.map((hour) => hour.price || 0));
				strip.dataset.top = String(top);
				const place = (holder, index, text, className) => {
					const label = document.createElement('span');
					label.className = className;
					label.style.left = `${(index / hours.length) * 100}%`;
					label.textContent = text;
					holder.appendChild(label);
				};
				hours.forEach((hour, index) => {
					const bar = document.createElement('span');
					bar.className = 'pb-charger-bar';
					bar.dataset.hour = String(index);
					if (hour.category) bar.dataset.category = hour.category;
					if (index > 0 && hour.date.getHours() === 0) bar.classList.add('is-midnight');
					const fill = document.createElement('i');
					fill.style.height = hour.price === null ? '8%' : `${Math.max(8, (hour.price / top) * 100)}%`;
					bar.appendChild(fill);
					strip.appendChild(bar);
					// Today's name only where there is room for it before tomorrow's
					if ((index === 0 && hour.date.getHours() <= 19) || (index > 0 && hour.date.getHours() === 0)) place(days, index, dayText(hour.date), 'pb-charger-day');
					if (hour.date.getHours() % 3 === 0) place(axis, index, pad(hour.date.getHours()), 'pb-charger-tick');
				});
			}

			// A tap chooses one hour; a tap after it, or a drag, makes it a period
			let anchor = null;
			function pickHour(index) {
				anchor = pick.start !== null && pick.end === pick.start && index > pick.start ? pick.start : index;
				pick = { start: anchor, end: index };
			}

			function stripIndex(event) {
				const rect = el('pbChargerHours').getBoundingClientRect();
				const share = (event.clientX - rect.left) / rect.width;
				return Math.min(hours.length - 1, Math.max(0, Math.floor(share * hours.length)));
			}

			function step(what, by) {
				if (what === 'price') {
					choice.maxPrice = Math.min(20, Math.max(0.1, Math.round(((choice.maxPrice || 2) + by * 0.1) * 10) / 10));
					choice.maxTouched = true;
				} else if (what === 'ready') {
					choice.ready = Math.min(hours.length - 1, Math.max(0, choice.ready + by));
				} else if (what === 'kwh') {
					choice.kwh = Math.min(150, Math.max(5, (Math.round(choice.kwh / 5) + by) * 5));
				} else if (what === 'battery') {
					choice.batteryLimit = Math.min(95, Math.max(batteryLowest(), (Math.round(choice.batteryLimit / 5) + by) * 5));
					choice.batteryTouched = choice.limitTouched = true;
				} else if (what === 'start') {
					pick.start = Math.min(pick.end, Math.max(0, pick.start + by));
				} else {
					pick.end = Math.min(hours.length - 1, Math.max(pick.start, pick.end + by));
				}
			}

			const eco = () => choice.mode === 'eco';
			const over = (hour) => eco() && hour.price !== null && hour.price > choice.maxPrice;
			const kr = (value) => `${pbDecimal(value.toFixed(2))} kr`;

			// Eco starts at the average price of the period, or of this hour when charging now, until it is changed
			function defaultMaxPrice() {
				if (choice.maxTouched) return;
				let chosen = hours.slice(0, 1);
				if (choice.when === 'once') chosen = hours.slice(pick.start, pick.end + 1);
				else if (choice.when === 'ready') chosen = hours.slice(0, choice.ready + 1);
				const known = chosen.filter((hour) => hour.price !== null);
				const average = known.length ? known.reduce((sum, hour) => sum + hour.price, 0) / known.length : 2;
				choice.maxPrice = Math.max(0.1, Math.round(average * 10) / 10);
			}

			// Charging now runs until the car is unplugged: with Eco the chart then shows every hour it will charge in
			const span = () => (choice.when === 'once' ? pick : { start: 0, end: hours.length - 1 });

			// How much of an hour is left to charge in: the one going on now only from now on
			function share(index) {
				if (index > 0) return 1;
				return Math.max(0, 1 - (Date.now() - hours[0].date.getTime()) / 3600000);
			}

			function fact(id, value, note) {
				el(id).querySelector('strong').textContent = value;
				el(id).querySelector('small').textContent = note || '';
			}

			// What the period gives at the charger's power, and what it costs at the hours' prices
			function paintFacts(indexes, first) {
				const kw = chargeKw;
				const energy = indexes.reduce((sum, index) => sum + kw * share(index), 0);
				const priced = indexes.filter((index) => hours[index].price !== null);
				const cost = priced.reduce((sum, index) => sum + kw * share(index) * hours[index].price, 0);
				const pricedEnergy = priced.reduce((sum, index) => sum + kw * share(index), 0);
				if (first) {
					fact('pbChargerFactWhen', first.text, first.note);
				} else {
					const total = span().end - span().start + 1;
					fact('pbChargerFactWhen', eco()
						? pbT('charger.hoursOf', { count: indexes.length, total })
						: (total === 1 ? pbT('charger.duration.one') : pbT('charger.duration.many', { count: total })), dayText(hours[span().start].date));
				}
				fact('pbChargerFactEnergy', indexes.length ? `≈ ${pbDecimal(energy.toFixed(0))} kWh` : '–',
					pbT('charger.atPower', { power: pbDecimal(String(kw)) }));
				fact('pbChargerFactCost', priced.length ? `≈ ${pbDecimal(cost.toFixed(0))} kr` : '–',
					pricedEnergy ? pbT('charger.average', { price: pbDecimal((cost / pricedEnergy).toFixed(2)) }) : '');
			}

			function paintHours() {
				const strip = el('pbChargerHours');
				const range = span();
				const once = choice.when === 'once';
				el('pbChargerEnds').hidden = !once;
				strip.classList.toggle('is-fixed', !once);
				strip.querySelectorAll('.pb-charger-bar').forEach((bar) => {
					const index = Number(bar.dataset.hour);
					bar.classList.toggle('is-in', index >= range.start && index <= range.end);
					bar.classList.toggle('is-over', over(hours[index]));
					bar.classList.remove('is-extra');
				});
				const limit = el('pbChargerLimitLine');
				limit.hidden = !eco();
				const top = Number(strip.dataset.top) || 1;
				limit.style.bottom = `${Math.min(100, (choice.maxPrice / top) * 100)}%`;
				if (once) {
					const start = hours[pick.start].date;
					const end = hourAfter(hours[pick.end].date);
					stamp(el('pbChargerStartText'), start);
					stamp(el('pbChargerEndText'), end);
				}
				const charged = [];
				for (let index = range.start; index <= range.end; index += 1) {
					if (!over(hours[index])) charged.push(index);
				}
				if (once) {
					paintFacts(charged, null);
					return;
				}
				// Charging now: the first run of hours under the max price, as the car may well be full after it
				const run = [];
				for (const index of charged) {
					if (run.length && index !== run[run.length - 1] + 1) break;
					run.push(index);
				}
				const first = run.length
					? { text: `${clockText(run[0] === 0 ? new Date() : hours[run[0]].date)}–${clockText(hourAfter(hours[run[run.length - 1]].date))}`, note: dayText(hours[run[0]].date) }
					: { text: '–', note: pbT('charger.noCheapHour') };
				paintFacts(run, first);
			}

			const batteryLowest = () => Math.ceil((batteryMin + 5) / 5) * 5;
			const readyEnd = () => hourAfter(hours[choice.ready].date);

			function stamp(output, date) {
				const day = document.createElement('small');
				day.textContent = dayText(date);
				output.replaceChildren(day, clockText(date));
			}

			// Ready by a time: the chart shows the hours the server chose, and the facts what they give and cost
			function paintReady() {
				const strip = el('pbChargerHours');
				const chosen = new Set(preview ? preview.hours : []);
				const extra = new Set(preview ? preview.extra_hours : []);
				strip.classList.add('is-fixed');
				strip.querySelectorAll('.pb-charger-bar').forEach((bar) => {
					const epoch = hours[Number(bar.dataset.hour)].date.getTime() / 1000;
					bar.classList.toggle('is-in', chosen.has(epoch));
					bar.classList.toggle('is-extra', extra.has(epoch));
					bar.classList.remove('is-over');
				});
				el('pbChargerLimitLine').hidden = !eco();
				el('pbChargerLimitLine').style.bottom = `${Math.min(100, (choice.maxPrice / (Number(strip.dataset.top) || 1)) * 100)}%`;
				stamp(el('pbChargerReadyText'), readyEnd());
				el('pbChargerKwhText').textContent = `${choice.kwh} kWh`;
				const note = el('pbChargerReadyNote');
				note.hidden = true;
				if (!preview) {
					['pbChargerFactWhen', 'pbChargerFactEnergy', 'pbChargerFactCost'].forEach((id) => fact(id, '–'));
					return;
				}
				const list = preview.hours;
				const whole = list.length > 0 && list[list.length - 1] - list[0] === (list.length - 1) * 3600;
				const from = new Date(Math.max(list[0] * 1000 || 0, Date.now()));
				const to = new Date(Math.min((list[list.length - 1] + 3600) * 1000, readyEnd().getTime()));
				fact('pbChargerFactWhen', whole ? `${clockText(from)}–${clockText(to)}` : pbT('charger.duration.many', { count: list.length }),
					whole ? dayText(from) : pbT('charger.firstAt', { time: clockText(from) }));
				fact('pbChargerFactEnergy', `${eco() && preview.extra_hours.length ? '≥' : '≈'} ${pbDecimal(preview.energy_kwh.toFixed(0))} kWh`,
					pbT('charger.atPower', { power: pbDecimal(String(chargeKw)) }));
				const price = preview.average_price;
				fact('pbChargerFactCost', price === null ? '–' : `≈ ${pbDecimal((price * preview.energy_kwh).toFixed(0))} kr`,
					price === null ? '' : pbT('charger.average', { price: pbDecimal(price.toFixed(2)) }));
				note.hidden = preview.enough && !preview.estimated;
				note.classList.toggle('is-wrong', !preview.enough);
				note.textContent = preview.enough
					? pbT('charger.readyEstimated')
					: pbT('charger.readyShort', { energy: pbDecimal(preview.energy_kwh.toFixed(0)), target: choice.kwh });
			}

			function batteryValue() {
				if (!batteryControl) return null;
				return choice.battery === 'save' ? 100 : choice.batteryLimit;
			}

			// A limit that leaves the battery something to give; near full, it is of no use to choose it
			const keepable = (advice) => advice.limit <= 80;

			function paintBattery() {
				el('pbChargerBattery').hidden = !batteryControl;
				if (!batteryControl) return;
				const advice = preview && preview.battery;
				if (advice && !choice.batteryTouched) choice.battery = advice.use ? 'use' : 'save';
				if (advice && !choice.limitTouched) choice.batteryLimit = keepable(advice) ? Math.max(batteryLowest(), advice.limit) : 50;
				form.querySelectorAll('[data-charger-group="battery"] [data-value]').forEach((button) => {
					const selected = button.dataset.value === choice.battery;
					button.classList.toggle('is-selected', selected);
					button.setAttribute('aria-pressed', String(selected));
				});
				el('pbChargerBatteryLimit').hidden = choice.battery !== 'use';
				const label = document.createElement('small');
				label.textContent = pbT('charger.batteryLeave');
				el('pbChargerBatteryText').replaceChildren(label, `${choice.batteryLimit} %`);
				el('pbChargerBatteryNote').textContent = pbT('charger.batteryLimitNote', { limit: choice.batteryLimit });
				// The advice is only shown when something else is chosen
				const followed = !advice || ((choice.battery === 'use') === advice.use && (!advice.use || choice.batteryLimit === advice.limit));
				el('pbChargerAdvice').hidden = followed;
				if (followed) return;
				const price = (value) => (typeof value === 'number' ? kr(value) : '–');
				el('pbChargerAdviceTitle').textContent = advice.use
					? pbT('charger.advice.use', { limit: advice.limit })
					: pbT('charger.advice.save');
				let text = pbT(`charger.advice.${advice.reason}`, {
					car: price(advice.car_price), later: price(advice.later_price), refill: price(advice.refill_price),
					spare: pbDecimal(String(advice.spare_kwh || 0)), soc: advice.soc || 0,
				});
				if (choice.battery === 'use' && !advice.use && keepable(advice) && advice.reason !== 'unknown') {
					text += ` ${pbT('charger.advice.limit', { limit: advice.limit })}`;
				}
				if (advice.estimated && advice.reason !== 'unknown') text += ` ${pbT('charger.advice.estimated')}`;
				el('pbChargerAdviceText').textContent = text;
			}

			// Ask again only when a choice changes the answer, and once the choosing has paused
			function askPreview() {
				const payload = { action: 'charger-preview', kind: { now: 'now', once: 'window', ready: 'ready' }[choice.when], mode: choice.mode, chip: choice.chip };
				if (eco()) payload.max_price = choice.maxPrice;
				if (choice.when === 'ready') Object.assign(payload, { end: localText(readyEnd()), kwh: choice.kwh });
				else if (choice.when === 'once') {
					if (!chosenWindow()) return;
					Object.assign(payload, chosenWindow());
				}
				const key = JSON.stringify(payload);
				if (key === previewKey) return;
				previewKey = key;
				window.clearTimeout(previewTimer);
				previewTimer = window.setTimeout(async () => {
					let answer = null;
					try {
						answer = await post(payload);
					} catch (_) {
						// Without an answer the choices still stand; there is only no advice
					}
					if (key !== previewKey) return;
					preview = answer;
					if (choice.when === 'ready') paintReady();
					paintBattery();
				}, preview ? 250 : 0);
			}

			function paintLimit() {
				el('pbChargerLimit').hidden = !eco();
				if (!eco()) return;
				el('pbChargerMaxText').textContent = kr(choice.maxPrice);
				const now = hours[0] ? hours[0].price : null;
				const note = el('pbChargerLimitNote');
				const shown = choice.when === 'now' && now !== null;
				note.textContent = shown ? pbT(now > choice.maxPrice ? 'charger.priceNowOver' : 'charger.priceNow', { price: kr(now) }) : '';
				note.classList.toggle('is-over', shown && now > choice.maxPrice);
			}

			// Weekdays from Monday (0), named as the browser's language names them
			function weekdayName(day) {
				const name = new Date(2024, 0, 1 + day).toLocaleDateString(document.documentElement.lang || 'da', { weekday: 'short' }).replace(/\.$/, '');
				return name.charAt(0).toUpperCase() + name.slice(1);
			}

			const mondayFirst = (date) => (date.getDay() + 6) % 7;

			function daysText(days) {
				const sorted = [...days].sort((a, b) => a - b);
				const key = sorted.join('');
				if (key === '0123456') return pbT('charger.days.all');
				if (key === '01234') return pbT('charger.days.weekdays');
				if (key === '56') return pbT('charger.days.weekend');
				return sorted.map((day) => weekdayName(day).toLowerCase()).join(', ');
			}

			function renderWeekdays() {
				const holder = el('pbChargerWeekdays');
				holder.textContent = '';
				for (let day = 0; day < 7; day += 1) {
					const button = document.createElement('button');
					button.type = 'button';
					button.className = 'pb-charger-chip pb-charger-weekday';
					button.dataset.weekday = String(day);
					button.textContent = weekdayName(day);
					holder.appendChild(button);
				}
			}

			// A plan that repeats: its first charging is the one the chart shows; the others follow on the chosen days
			function paintRepeat() {
				const planned = choice.when !== 'now';
				const ready = choice.when === 'ready';
				el('pbChargerRepeatBox').hidden = !planned;
				if (!planned) return;
				el('pbChargerRepeat').checked = choice.repeat;
				el('pbChargerWeekdays').hidden = !choice.repeat;
				el('pbChargerWeekdays').querySelectorAll('button').forEach((button) => {
					const selected = choice.days.has(Number(button.dataset.weekday));
					button.classList.toggle('is-selected', selected);
					button.setAttribute('aria-pressed', String(selected));
				});
				const repeatText = choice.repeat && choice.days.size
					? pbT(ready ? 'charger.repeatOnReady' : 'charger.repeatOn', { days: daysText(choice.days) })
					: pbT('charger.repeatOff');
				el('pbChargerRepeatText').textContent = repeatText.charAt(0).toUpperCase() + repeatText.slice(1);
				const note = el('pbChargerRepeatNote');
				note.hidden = !choice.repeat;
				note.classList.toggle('is-wrong', repeatProblem() !== '');
				note.textContent = repeatProblem() || pbT(ready ? 'charger.repeatNoteReady' : eco() ? 'charger.repeatNoteEco' : 'charger.repeatNote');
				el('pbChargerFactWhen').querySelector('span').textContent = pbT(choice.repeat ? 'charger.facts.first' : 'charger.facts.hours');
			}

			function repeatProblem() {
				if (!choice.repeat || pick.start === null) return '';
				if (!choice.days.size) return pbT('charger.repeatNoDay');
				return choice.when === 'once' && pick.end - pick.start + 1 > 24 ? pbT('charger.repeatTooLong') : '';
			}

			function chosenWindow() {
				if (pick.start === null || pick.start < 0) return null;
				return { start: localText(hours[pick.start].date), end: localText(hourAfter(hours[pick.end].date)) };
			}

			// A chip named after a car brand gets the brand's logo
			const brandFiles = {
				tesla: 'tesla.svg', polestar: 'polestar.svg', volkswagen: 'volkswagen.svg', vw: 'volkswagen.svg',
				skoda: 'skoda.svg', audi: 'audi.svg', bmw: 'bmw.svg', kia: 'kia.svg', hyundai: 'hyundai.svg',
				volvo: 'volvo.svg', renault: 'renault.svg', toyota: 'toyota.svg', nissan: 'nissan.svg', ford: 'ford.svg',
				mg: 'mg.svg', peugeot: 'peugeot.svg', opel: 'opel.svg', citroen: 'citroen.svg', mini: 'mini.svg',
				seat: 'seat.svg', dacia: 'dacia.svg', fiat: 'fiat.svg', smart: 'smart.svg', subaru: 'subaru.svg',
				mazda: 'mazda.svg', honda: 'honda.svg', lucid: 'lucid.svg', porsche: 'porsche.svg', cupra: 'cupra.png',
				mercedes: 'mercedes.png', mercedesbenz: 'mercedes.png', benz: 'mercedes.png', byd: 'byd.png',
				xpeng: 'xpeng.png', jaguar: 'jaguar.png',
			};

			function brandLogo(name) {
				const words = String(name || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().split(/[^a-z0-9]+/);
				const joined = words.join('');
				const brand = words.find((word) => brandFiles[word]) || (brandFiles[joined] ? joined : '');
				if (!brand) return null;
				const logo = document.createElement('span');
				logo.className = 'pb-brand-logo';
				logo.setAttribute('aria-hidden', 'true');
				logo.style.setProperty('--logo', `url("/powerbuddy/static/brands/${brandFiles[brand]}")`);
				return logo;
			}

			function chipLabel(chip) {
				return chip.name || pbT('charger.chipNumber', { number: chip.id });
			}

			// Without a login the chip has no name; then the card shows the mode only
			async function askChipNames() {
				chipNamesAsked = true;
				try {
					(await post({ action: 'charger-status' })).chips.forEach((chip) => chipNames.set(chip.id, chipLabel(chip)));
					if (lastData) window.powerBuddyUpdateCharger(lastData);
				} catch (_) {
					chipNamesAsked = false;
				}
			}

			// ?simulate=charging, scheduled, price_wait or complete shows the card as it would look; nothing can be controlled then
			function simulation(data) {
				const now = Date.now() / 1000;
				const hour = 3600;
				const night = new Date();
				night.setHours(24, 0, 0, 0);
				const midnight = night.getTime() / 1000;
				const states = {
					charging: { charger_state: 'charging', charger_charging: true, charger_power_w: 7200, charger_control: 'scheduled', charger_start_epoch: now - hour, charger_end_epoch: now + 5 * hour, charger_session_kwh: 7.4 },
					scheduled: { charger_state: 'scheduled', charger_control: 'scheduled', charger_start_epoch: midnight, charger_end_epoch: midnight + 6 * hour, charger_session_kwh: 0 },
					complete: { charger_state: 'complete', charger_control: 'normal', charger_session_kwh: 38.2 },
					price_wait: { charger_state: 'price_wait', charger_control: 'scheduled', charger_start_epoch: now - hour, charger_end_epoch: now + 5 * hour, charger_session_kwh: 3.1, charger_charge_mode: 'eco', charger_max_price: 2 },
				};
				const state = states[simulated] || states.charging;
				const planned = state.charger_control !== 'normal';
				return {
					...data,
					charger_configured: true,
					charger_available: true,
					charger_charging: false,
					charger_power_w: 0,
					charger_car_connected: true,
					charger_charge_mode: planned ? 'standard' : null,
					charger_max_price: null,
					charger_chip: planned ? ([...chipNames.keys()][0] || 1) : null,
					...state,
					charger_can_control: false,
				};
			}

			function render() {
				form.querySelectorAll('[data-charger-group]').forEach((group) => {
					group.querySelectorAll('[data-value]').forEach((button) => {
						const selected = button.dataset.value === choice[group.dataset.chargerGroup];
						button.classList.toggle('is-selected', selected);
						button.setAttribute('aria-pressed', String(selected));
					});
				});
				el('pbChargerChips').querySelectorAll('button').forEach((button) => {
					const selected = Number(button.dataset.chip) === choice.chip;
					button.classList.toggle('is-selected', selected);
					button.setAttribute('aria-pressed', String(selected));
				});
				const once = choice.when === 'once';
				const ready = choice.when === 'ready';
				const planned = once || ready;
				el('pbChargerWindow').hidden = !planned && !eco();
				el('pbChargerReady').hidden = !ready;
				el('pbChargerReadyNote').hidden = true;
				el('pbChargerPeriodLabel').textContent = pbT(ready ? 'charger.cheapest' : 'charger.period');
				el('pbChargerHours').classList.toggle('is-ready', ready);
				el('pbChargerFactWhen').querySelector('span').textContent = pbT(planned ? 'charger.facts.hours' : 'charger.facts.next');
				el('pbChargerSubmitText').textContent = pbT(planned ? 'charger.schedule' : 'charger.start');
				if (hours.length) {
					defaultMaxPrice();
					if (ready) {
						el('pbChargerEnds').hidden = true;
						paintReady();
					} else if (once || eco()) paintHours();
					paintLimit();
				}
				if (hours.length) paintRepeat();
				el('pbChargerSubmit').disabled = planned && ((once && !chosenWindow()) || repeatProblem() !== '');
				el('pbChargerHelp').textContent = [pbT(!planned ? 'charger.help.now' : (choice.repeat ? 'charger.help.repeat' : 'charger.help.once'))]
					.concat(eco() ? [pbT(ready ? 'charger.help.ecoReady' : 'charger.help.eco')] : []).join(' ');
				paintBattery();
				if (hours.length) askPreview();
			}

			function fill(data) {
				// The dialog starts on Charge now, and on Plan when it opens to change a plan
				const target = typeof data.charger_target_kwh === 'number' ? data.charger_target_kwh : null;
				choice.when = 'now';
				if (data.charger_control === 'scheduled') choice.when = target === null ? 'once' : 'ready';
				// Changing a plan asks for what the car still needs of it
				choice.kwh = target === null ? 30 : Math.max(5, Math.ceil((target - (data.charger_charged_kwh || 0)) / 5) * 5);
				batteryControl = data.battery_control === true;
				batteryMin = Number(data.battery_min_soc) || 5;
				choice.batteryTouched = typeof data.charger_battery_limit === 'number';
				choice.battery = choice.batteryTouched && data.charger_battery_limit < 100 ? 'use' : 'save';
				choice.limitTouched = choice.battery === 'use';
				choice.batteryLimit = choice.battery === 'use' ? data.charger_battery_limit : 50;
				preview = null;
				previewKey = '';
				choice.days = new Set(data.repeat_days || []);
				choice.repeat = choice.days.size > 0;
				renderWeekdays();
				choice.mode = data.charge_mode === 4 ? 'eco' : 'standard';
				if (typeof data.charge_kw === 'number' && data.charge_kw > 0) chargeKw = data.charge_kw;
				choice.maxTouched = choice.mode === 'eco' && typeof data.max_price === 'number';
				if (choice.maxTouched) choice.maxPrice = data.max_price;
				const chips = [{ id: 0, name: pbT('charger.noChip') }].concat(data.chips || []);
				const wanted = data.chip !== null ? data.chip : data.active_chip;
				choice.chip = chips.some((chip) => chip.id === wanted) ? wanted : (chips[1] || chips[0]).id;
				const holder = el('pbChargerChips');
				holder.textContent = '';
				chips.forEach((chip) => {
					const button = document.createElement('button');
					button.type = 'button';
					button.className = 'pb-charger-chip';
					button.dataset.chip = String(chip.id);
					const label = document.createElement('span');
					label.textContent = chipLabel(chip);
					const logo = brandLogo(chip.name);
					if (logo) button.appendChild(logo);
					button.appendChild(label);
					if (chip.id) chipNames.set(chip.id, chipLabel(chip));
					holder.appendChild(button);
				});
				buildHours();
				renderHours();
				pickFrom(target === null ? data : {});
				// Ready by the plan's time, or else the next 07:00
				choice.ready = target === null ? -1 : hourIndex(new Date(data.charger_end_epoch * 1000 - 60000));
				if (choice.ready < 0) choice.ready = Math.max(0, hours.findIndex((hour, index) => index > 0 && hour.date.getHours() === 6));
				render();
			}

			function closeModal() {
				modal.classList.remove('open');
				modal.setAttribute('aria-hidden', 'true');
				document.body.classList.remove('pb-modal-open');
				document.body.style.overflow = '';
			}

			async function openModal() {
				const button = el('pbChargerOpen');
				button.disabled = true;
				try {
					fill(await post({ action: 'charger-status' }));
					el('pbChargerStatus').textContent = '';
					modal.classList.add('open');
					modal.setAttribute('aria-hidden', 'false');
					form.scrollTop = 0;
					document.body.classList.add('pb-modal-open');
					document.body.style.overflow = 'hidden';
				} catch (error) {
					el('pbChargerMeta').textContent = errorText(error);
				} finally {
					button.disabled = false;
				}
			}

			async function command(payload, button, showError) {
				button.disabled = true;
				try {
					window.powerBuddyUpdateCharger({ ...(await post(payload)), charger_can_control: true });
					closeModal();
				} catch (error) {
					showError(errorText(error));
				} finally {
					button.disabled = false;
				}
			}

			function openSettings() {
				document.querySelector('[data-menu-action="settings"]').click();
			}

			// What the plan charges with, under the state: the mode and the chip, with its logo
			function renderPlan(data) {
				const plan = el('pbChargerPlan');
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
				const name = data.charger_chip ? chipNames.get(data.charger_chip) : '';
				if (!name) return;
				const chip = document.createElement('span');
				chip.className = 'pb-charger-plan-item';
				const logo = brandLogo(name);
				if (logo) chip.appendChild(logo);
				chip.append(name);
				plan.appendChild(chip);
			}

			window.powerBuddyUpdateCharger = function (data) {
				if (!card) return;
				if (data && data.charger_can_control === true && !chipNamesAsked) askChipNames();
				if (simulated) data = simulation(data || {});
				lastData = data;
				const wasHidden = card.hidden;
				card.hidden = !(data && data.charger_configured);
				if (wasHidden !== card.hidden) window.dispatchEvent(new Event('resize'));
				if (card.hidden) return;

				const state = data.charger_state;
				const control = data.charger_control;
				const online = data.charger_available === true;
				const canControl = data.charger_can_control === true;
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
				el('pbChargerState').textContent = title;
				el('pbChargerMeta').textContent = meta;
				renderPlan(data);
				const open = el('pbChargerOpen');
				let opening = 'open';
				if (state === 'charging' || control === 'charging') opening = 'changeCharging';
				else if (control === 'scheduled') opening = 'changePlan';
				open.hidden = !canControl || !online;
				open.classList.toggle('is-start', opening === 'open');
				open.querySelector('use').setAttribute('href', opening === 'open' ? '#pb-i-bolt' : '#pb-i-edit');
				open.querySelector('span').textContent = pbT(`charger.${opening}`);
				// One button ends what is going on now, and says what that is
				let ending = null;
				if (control === 'blocked') ending = 'allow';
				else if (state === 'charging' || control === 'charging') ending = 'stop';
				else if (control === 'scheduled') ending = 'cancel';
				document.querySelectorAll('.pb-charger-end').forEach((button) => {
					button.hidden = !canControl || !online || !ending;
					if (!ending) return;
					button.dataset.command = ending === 'stop' ? 'charger-stop' : 'charger-release';
					button.title = pbT(`charger.${ending}Help`);
					button.classList.toggle('is-stop', ending !== 'allow');
					button.classList.toggle('is-start', ending === 'allow');
					button.querySelector('use').setAttribute('href', { stop: '#pb-i-stop', cancel: '#pb-i-cancel', allow: '#pb-i-unlock' }[ending]);
					button.querySelector('span').textContent = pbT(`charger.${ending}`);
				});
				const needsSetup = canControl && (state === 'setup' || state === 'wrong_password');
				el('pbChargerSetup').hidden = !needsSetup;
				const actionable = canControl && (online || needsSetup) && !wide.matches;
				card.classList.toggle('is-actionable', actionable);
				if (actionable) {
					card.setAttribute('role', 'button');
					card.tabIndex = 0;
				} else {
					card.removeAttribute('role');
					card.removeAttribute('tabindex');
				}
			};

			if (card && modal && form) {
				const openFromTile = () => {
					if (!card.classList.contains('is-actionable')) return;
					if (el('pbChargerSetup').hidden) openModal();
					else openSettings();
				};
				card.addEventListener('click', (event) => {
					if (!event.target.closest('button')) openFromTile();
				});
				card.addEventListener('keydown', (event) => {
					if (event.target !== card || (event.key !== 'Enter' && event.key !== ' ')) return;
					event.preventDefault();
					openFromTile();
				});
				[['pbChargerEnd', 'pbChargerMeta'], ['pbChargerEndDialog', 'pbChargerStatus']].forEach(([id, status]) => {
					el(id).addEventListener('click', (event) => {
						const button = event.currentTarget;
						command({ action: button.dataset.command }, button, (text) => { el(status).textContent = text; });
					});
				});
				el('pbChargerOpen').addEventListener('click', openModal);
				el('pbChargerSetup').addEventListener('click', openSettings);
				el('pbChargerModalClose').addEventListener('click', closeModal);
				modal.addEventListener('click', (event) => {
					if (event.target === modal) closeModal();
				});
				document.addEventListener('keydown', (event) => {
					if (event.key === 'Escape' && modal.classList.contains('open')) closeModal();
				});
				form.addEventListener('click', (event) => {
					const button = event.target.closest('button');
					if (!button) return;
					const group = button.closest('[data-charger-group]');
					if (group) {
						const name = group.dataset.chargerGroup;
						// The first answer for another kind of charging is asked for at once
						if (name === 'when' && choice.when !== button.dataset.value) preview = null;
						if (name === 'battery') choice.batteryTouched = true;
						choice[name] = button.dataset.value;
					}
					else if (button.id === 'pbChargerAdviceUse') choice.batteryTouched = choice.limitTouched = false;
					else if (button.dataset.step) step(button.dataset.step, Number(button.dataset.by));
					else if (button.dataset.weekday) {
						const day = Number(button.dataset.weekday);
						if (choice.days.has(day)) choice.days.delete(day);
						else choice.days.add(day);
					}
					else if (button.dataset.chip) choice.chip = Number(button.dataset.chip);
					else return;
					render();
				});
				// The repeat switch renders on its change, once its choice is known
				form.addEventListener('input', (event) => {
					if (event.target.id !== 'pbChargerRepeat') render();
				});
				el('pbChargerRepeat').addEventListener('change', (event) => {
					choice.repeat = event.target.checked;
					// The first time on, the plan repeats on the day its first charging starts
					if (choice.repeat && !choice.days.size && pick.start !== null) choice.days.add(mondayFirst(choice.when === 'ready' ? readyEnd() : hours[pick.start].date));
					render();
				});
				const strip = el('pbChargerHours');
				let dragging = false;
				let before = null;
				strip.addEventListener('pointerdown', (event) => {
					if (!hours.length || choice.when !== 'once') return;
					dragging = true;
					before = { pick, anchor };
					strip.setPointerCapture(event.pointerId);
					pickHour(stripIndex(event));
					render();
				});
				strip.addEventListener('pointermove', (event) => {
					if (!dragging) return;
					const index = stripIndex(event);
					if (index === pick.start && index === pick.end) return;
					pick = { start: Math.min(anchor, index), end: Math.max(anchor, index) };
					render();
				});
				strip.addEventListener('pointerup', () => { dragging = false; });
				// The touch became a scroll of the dialog: the period stays as it was
				strip.addEventListener('pointercancel', () => {
					if (!dragging) return;
					dragging = false;
					({ pick, anchor } = before);
					render();
				});
				form.addEventListener('submit', (event) => {
					event.preventDefault();
					const once = choice.when === 'once';
					const ready = choice.when === 'ready';
					const action = { now: 'charger-start', once: 'charger-schedule', ready: 'charger-ready' }[choice.when];
					const payload = { action, mode: choice.mode, chip: choice.chip, battery: batteryValue() };
					if (eco()) payload.max_price = choice.maxPrice;
					if (ready) Object.assign(payload, { end: localText(readyEnd()), kwh: choice.kwh });
					if ((once || ready) && choice.repeat) payload.repeat = [...choice.days].sort((a, b) => a - b);
					if (once) Object.assign(payload, chosenWindow());
					command(payload, el('pbChargerSubmit'), (text) => { el('pbChargerStatus').textContent = text; });
				});
			}

			function fillSetup(data) {
				hasPassword = data.has_password;
				el('pbChargerSetupBox').hidden = false;
				el('pbChargerHost').value = data.host || '';
				el('pbChargerPassword').value = '';
				el('pbChargerPassword').placeholder = pbT(hasPassword ? 'charger.settings.passwordSaved' : 'charger.settings.password');
			}

			if (setupForm) {
				const status = el('pbChargerSetupStatus');
				const settingsItem = document.querySelector('[data-menu-action="settings"]');
				if (settingsItem) {
					settingsItem.addEventListener('click', async () => {
						status.textContent = '';
						try {
							fillSetup(await post({ action: 'charger-status' }));
						} catch (_) {
							// Without a status there is nothing to set up, and the section stays hidden.
						}
					});
				}
				setupForm.addEventListener('submit', async (event) => {
					event.preventDefault();
					const host = el('pbChargerHost').value.trim();
					if (!host && !hasPassword) {
						el('pbChargerHost').focus();
						return;
					}
					const button = el('pbChargerSave');
					button.disabled = true;
					status.textContent = pbT('charger.settings.checking');
					try {
						fillSetup(await post({ action: 'charger-setup', host, password: el('pbChargerPassword').value }));
						status.textContent = pbT(host ? 'charger.settings.saved' : 'charger.settings.removed');
					} catch (error) {
						status.textContent = errorText(error);
					} finally {
						button.disabled = false;
					}
				});
			}
		})();
