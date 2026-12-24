# Changelog

All notable changes to VNS PowerBuddy. Versions are tagged `vX.Y.Z` and published as GitHub releases.

## 1.0.43 (2026-12-24)

### Fixed
- The icons of what was bought and saved in the statistics have the same colour as their numbers.

## 1.0.42 (2026-12-24)

### Added
- The statistics show what the electric car was charged with, in kWh and as its part of the bill: a figure of its own,
  a part of the bars in kWh, and a column in the numbers. It comes from the charger's own counter (Fronius
  Wattpilot connected from the settings) and is counted from this version on; without a charger nothing changes.
- The statistics show what the home battery was charged with: from the grid, with what it cost, and from the sun. It is
  worked out for the earlier months too.
- The statistics show what the solar panels' power was worth, under what they produced.
- The bars in kWh show in colours where what was used came from: bought, from the sun, from the battery and to the car.
  What was sold stands under the line.
- A dashed line across the bars shows the average of the days or months.
- The running month's bill says that it is so far, and once seven whole days have passed, a bar and a careful estimate
  under every figure show what it may end at.
- A month is compared with the same month a year before, when all its days were measured: what was used, the bill, the
  sun and the savings, more or less. The running month is compared with the same days.

### Changed
- Under what was bought the statistics say which price was paid and which is the average of all hours.
- When the car is full, or has had the energy the plan was to give, the charger's card keeps saying "Done" after the
  plan has ended, with the energy charged, instead of a red "May not charge". It still may not charge again before it
  is allowed to or unplugged.

### Fixed
- "Done" stands in the middle of the charger's row on a phone, also with the plan's line under it.
- A charger that refuses to end its session while the car is plugged in is asked once an hour, not every minute.

## 1.0.41 (2026-12-23)

### Changed
- The login dialog has a new look: it says what the login is for, the password can be shown, and a wrong password
  marks the field. The login in the plan's dialog has the same field. The field has
  the focus when the dialog opens.

### Fixed
- On an iPhone the password field has the focus also when the login comes from a press on an hour or on Pause.

## 1.0.40 (2026-12-23)

### Changed
- A login follows the browser and no longer its address, so a phone stays logged in when it goes from Wi-Fi to mobile
  data. It still ends after `POWERBUDDY_DASHBOARD_SESSION_TTL_SECONDS` (24 hours).

### Fixed
- The charger's card says "Log in to control" when the visitor is not logged in, and opens the login and then the
  charger's dialog. Before, its button was just gone, as when a phone left the home network.

## 1.0.39 (2026-12-23)

### Changed
- A swipe on the statistics' top card changes the month as the arrows do: the numbers change and the card stays
  where it is, instead of sliding out with the finger.

## 1.0.38 (2026-12-22)

### Added
- Electric heating: a switch in the settings gives the reduced elafgift on what is bought over 4,000 kWh in a
  calendar year, and says how much has been bought so far this year. The planner, the chart and `/tariff` use the
  rate paid now; in the statistics each hour gets the rate it had (an hour that crosses the limit pays both in
  proportion). The limit and the reduced rate are `POWERBUDDY_TARIFF_ELECTRIC_HEATING_THRESHOLD_KWH` (4000) and
  `POWERBUDDY_TARIFF_ELECTRIC_HEATING_ELAFGIFT_ORE` (0.8). While the elafgift is 0.8 øre for everyone (2026 and
  2027) it changes nothing.

## 1.0.37 (2026-12-22)

### Added
- Statistics: a kr/kWh choice over the chart shows what the house used each day or month instead of the bill, the
  readout says how much was used a day (or month) on average, and the table has a column for it. On a phone the units
  go up into the table's headings and the date is shorter, so the five columns fit.

### Changed
- `?pbMode=flow`: the price stands in the corner as a chip in the colour of its level, with the level in short words
  (Lav pris, Høj pris) when there is room. Before, it looked like stray text.
- In a frame (`?pbMode=embed`) the statistics' home and menu buttons stand where the dashboard has its buttons: on
  their own row above the cards, and on a narrow frame in the first card's corner. The layout no longer jumps when
  you switch between the two pages.
- In a frame the statistics' chart takes the height the frame has left (between 160 and 360 px), so the page fits
  without a scrollbar where there is room.

## 1.0.36 (2026-12-22)

### Added
- `?pbMode=flow` shows the energy as a drawing, for a frame on another page: the inverter in the middle, the solar
  panels above, the grid to the left, the battery to the right with its charge as a ring, the house below and the car's
  charger while a car is plugged in. Each point's line moves slowly the way the energy runs, in the point's colour, and
  is grey under 10 W with a dash for its value, and an arrow on it shows the way. The price stands in a corner. It is a light page like
  `?pbMode=figures`, its height follows its width, and a narrow frame gets the points closer together. The page around
  it may say how high it may grow (`postMessage({ type: 'powerbuddy-flow-space', height })`), and the rows then spread
  out to fill it, up to half again.
- `&static=1` keeps the drawing's lines still, so nothing is drawn between updates. The Electron app, which draws
  without a GPU, gets that by default (the moving lines cost it most of a CPU core); `&static=0` moves them there too.
- `?simulate=charge`, `discharge`, `sell`, `buy` or `car` shows the live figures (also on the dashboard) as they would
  look then, without controlling the battery or the charger.

### Changed
- `?pbMode=figures`, the key figures for a frame on another page, is now a page of its own: only the figures and one
  small script (`hero.js`), without the chart, menu, dialogs and the dashboard's script. It has a quarter of the
  elements and an eighth of the script it had, asks only for the live figures (every five seconds), and shows the
  price, the energy figures and the charger as before. `?pbMode=embed` is still the whole dashboard without the name.

## 1.0.35 (2026-12-21)

### Added
- A button next to the menu opens the statistics. It takes the place of the menu item.
- The statistics can be pulled down to refresh on a phone, as the dashboard can. The chosen month stays.
- On a phone a swipe on the statistics' top card changes the month: to the right for the month before, to the left for
  the next one.

### Changed
- The statistics have the same header and menu as the dashboard, with a button back to it. The month is chosen on the
  top card.
- Statistics: bought energy has the colour of the month's bill. Before, it followed the price paid against the average
  price, which with a battery is nearly always lower, so it was always amber.
- Statistics: below what was saved stands how much of it came from the solar panels and from the battery. What the bill
  would have been without them now stands below the bill.
- Statistics: on a wide screen the bill and the key figures have the same size and stand on the same lines.
- Statistics: the figures of another month show at once, while its days are being fetched.
- On a phone the line under the name is gone, so the new button does not make the page taller.
- A swipe sideways no longer pulls the dashboard to refresh.

## 1.0.34 (2026-12-21)

### Added
- `POWERBUDDY_FEED_IN_SPOT_FEE_ORE` counts sold energy at the spot price less a fee, as many suppliers pay it, instead
  of the fixed `POWERBUDDY_FEED_IN_TARIFF_ORE`, in the planning and in the statistics (there for hours from then on).
  Without it the fixed price is used as before.

### Changed
- Statistics: the bill is what was bought, as on the supplier's bill. What was sold is paid out separately and no longer
  subtracted; the amount after sales is shown below it.
- Statistics: what was saved is one figure for the whole installation, against a house with neither solar panels nor
  battery, and shows what the bill would have been. The solar panels show what they produced.
- Statistics: money paid is never green, only amber or red. A month's bill is red from 1,000 kr. Sold energy is always
  green and the sun always yellow.
- The planning reckons with what the inverter does in an hour on hold: the battery does not discharge, but solar surplus
  still charges it. Before, the surplus was counted as sold.
- On a phone the dashboard and the statistics cannot be zoomed, neither with two fingers nor with a double tap.

## 1.0.33 (2026-12-21)

### Added
- Statistics, in the menu: what the electricity came to per month and per day, bought and sold energy, the price paid
  against the average price, and what the battery and the solar panels saved. It goes back as far as there are
  measurements. Every hour is priced with the network tariff of its day and keeps its price when tariffs or taxes
  change. Subscriptions are not included. Green, amber and red show what is good and bad.
- The electricity meter's own counters are stored with every measurement (Fronius Smart Meter), so bought and sold
  energy follows the meter from now on, also over a pause.
- Three ways to show PowerBuddy in a frame on another page: `/powerbuddy?pbMode=embed` is the whole dashboard without
  its name and with a transparent background, `/powerbuddy?pbMode=compact` is the same, also
  the statistics, in about half the height or filling a taller frame, and `/powerbuddy?pbMode=figures` is the key
  figures alone.

### Changed
- On a phone the key figures stand in the middle of their columns.

## 1.0.32 (2026-12-21)

### Added
- The car can be ready by a time: choose when, and how many kWh it gets at least, and PowerBuddy charges in the
  cheapest hours until then, by the dashboard's own prices. The dialog shows the hours, the energy and the cost, and
  says so when there is not enough time. What the car has had is measured: a car that charges slower gets more hours.
  While tomorrow's prices are not known they are estimated from the day before. It can repeat on chosen weekdays, and
  Eco takes more than the chosen energy in the hours at or under the max price.
- For each charging it can be chosen whether the home battery is saved or used for the car, and how much must be left
  in it; at that level the car charges from the grid only. It applies while the car charges, also to the rest of the house. A battery the plan is filling goes on being
  filled, and an hour set by hand is left as it is. Charging that was planned before this follows the battery plan.
- The dialog starts on what it recommends for the battery, and down to what level: from the prices, the battery's
  expected level, what the house is expected to need in the dearer hours, and what filling it again costs. When
  something else is chosen it shows the recommendation and why, with a button to follow it.

### Fixed
- The dialogs for charging the car and for an hour's action scroll when they are taller than the screen, as on a
  phone, with their title and close button in place. Scrolling them does not pull to refresh the page, and a scroll
  that starts on the price chart does not change the chosen period.

## 1.0.31 (2026-12-20)

### Added
- The EV charger (Fronius Wattpilot) has its own card on the dashboard, with a live connection on the local network.
- One-time charging: the car may charge in a chosen period, e.g. tomorrow 00:00-06:00, and not outside it. When the
  period ends the car stays blocked, also the next night, until you allow it again or unplug it.
- Charge now and stop, with a choice of charging mode (Standard or Eco) and of the ID chip the charging goes on.
- The dialog opens on Charge now, with Plan beside it; it opens on Plan when there is a plan to change.
- A plan can repeat on chosen weekdays, with the same period, mode, chip and max price. The dialog shows the price
  and energy of its first charging and says what the next ones are built on; the car may not charge between them,
  and Stop skips to the next one.
- A charger that needs a chip or the app is not kept blocked after Stop or a plan's end: its session is ended, and
  it waits for a chip again, so there is nothing to unblock. An open charger stays blocked until the car is unplugged.
- The charger's address and password are set in the dashboard's settings and checked before they are saved.
- The period is chosen on a small price chart from now to the end of tomorrow: drag across it, or tap the first and
  the last hour, and move the start and end an hour at a time. It says how many hours it is and their average price.
- Eco has a max price: the car charges only in the hours at or under it, by the dashboard's own prices with tariffs,
  and the chart shows which hours those are. An hour whose price is not known does not stop the charging. With
  Charge now, the chart shows the hours it will charge in.
- The dialog estimates the energy and the cost of a period from the hours' prices and the car's charging power,
  `POWERBUDDY_WATTPILOT_CHARGE_KW` (11 kW by default); with Charge now and Eco, of the next run of cheap hours.
- The charger card shows the plan's mode and chip. A chip named after a car brand shows the brand's logo.
- `?simulate=charging` (or `scheduled`, `price_wait`, `complete`) on the dashboard's address shows the charger card as it would look
  then, without controlling anything.

### Changed
- The top of the dashboard is one surface instead of a row of boxes. On a wide screen the price, the energy and the
  charger stand in one row; on a phone the price and the consumption share the top. The next, cheapest and priciest
  price are gone from it, as the chart shows them.
- The settings dialog is lower: its two switches stand side by side where there is room, and Escape closes it.
- Pause always asks before it stops PowerBuddy, also while it only follows the plan.
- The consumption says where most of the power comes from, in its colour (red from the grid, green from the battery,
  yellow from the sun), and the solar panels whether they produce. The price has the colour of its bar in the chart.
- Claude plans with `claude-opus-5-5` by default and answers through structured outputs, which newer models need
  instead of a forced tool; the timeout is 120 seconds by default, as they think before they answer.
- In winter the plan charges in only as many of the cheapest night hours as it takes to fill the battery at full
  power (about four from empty), not always the four cheapest hours plus two more, and never charges a full battery.
- A plan is made again when a fresh plan from current data, such as a newer consumption forecast or start SOC,
  would cost at least `POWERBUDDY_REPLAN_MIN_SAVING_ORE` (50 øre by default) less. Before, a plan only changed when
  the prices did, and tomorrow's plan from the afternoon kept holds the evening's data no longer supported.

### Fixed
- The battery capacity read from the inverter is kept, so a restart that cannot reach the inverter plans with the
  real battery instead of the 13.8 kWh default.

## 1.0.30 (2026-12-18)

### Added
- `POWERBUDDY_DASHBOARD_TRUST_SAME_NETWORK`: visitors on the same network as the server are logged in automatically,
  also through Cloudflare, and the battery links to the inverter for them. Off by default.

### Changed
- The login dialog is as small as its content instead of as wide as the log, has no empty scrollbar track, and its
  button has a padlock.

## 1.0.29 (2026-12-18)

### Changed
- Behind Cloudflare the visitor's address is read from `CF-Connecting-IP`, and only when the request comes from
  Cloudflare. Logins and trusted IPs go by that one address.

### Security
- A made-up `X-Forwarded-For` header could pass as a trusted IP and open the dashboard without a login. The header is
  now read from the nearest proxy outwards, and only past internal addresses.

## 1.0.28 (2026-11-30)

### Changed
- The energy tiles (grid, solar, consumption, battery) use matching line icons in tinted chips instead of emojis.
  Each tile takes the colour of its state (buying/selling, charging/discharging), and the battery icon fills with
  the charge level. The grid icon changes to an unplugged one in backup mode, and the login button shows a drawn
  padlock.
- On wider screens the price card shows the next slot, the cheapest and the priciest slot ahead, each with its
  time and price colour. The phone view is unchanged in height, so it still fits an iPhone screen without scrolling.
- The chart shows the Auto icons more quietly so charge, hold and discharge stand out, gives the price labels more
  room, and explains the hatching ("Planned action") on wider screens.
- The action dialog opens with the hour, day, price and price level at the top, and marks an hour you have set yourself.
  The four actions are cards with matching icons and a short description each. The action in force is marked "Now"
  instead of looking disabled. Full or half hours is a segmented control, and the save button has an icon.

### Added
- A setting to show prices with or without transport and fees (network tariff, Energinet, electricity tax).
  Without them the chart shows the electricity price with VAT, as the supplier's app does. The planner always
  uses the full price.

### Fixed
- Energinet's tariffs default to the 2026 rate of 11.5 øre/kWh excl. VAT (transmission network tariff 4.3 +
  system tariff 7.2). The old default of 6.0 øre made every price about 7 øre too low.
- `.env.example` documents `POWERBUDDY_PRICE_SUPPLIER_MARKUP_ORE`.
- The menu closes when you tap or click anywhere outside it, and with Escape.
- The action dialog's confirmations used the hour's price in øre as if it were kroner, so they showed a price 100
  times too high, and the warning about discharging at a cheap price could never appear.

### Docs
- Added this changelog, with the history of every release so far.

## 1.0.27 (2026-11-19)

### Changed
- The price bars show the full price per kWh: spot + supplier markup + network tariff + Energinet + electricity
  tax + VAT, exactly the price the planner optimises. The network tariff was missing before, so the expensive
  17-21 peak window could not be seen and correct decisions could look like holds in expensive hours.
- One shared price model (`tariff_service.total_tariff_ore_24h`) is used by the planner, the chart, `/prices`,
  `/tariff` and the chart data.
- The electricity tax default is now 0.8 øre/kWh (EU minimum for 2026-2027). Check
  `POWERBUDDY_TARIFF_ELAFGIFT_ORE` if it is set in `.env`.

### Removed
- `POWERBUDDY_PRICE_TRANSPORT_FIXED_ORE` is no longer used.

## 1.0.26 (2026-11-19)

### Changed
- `hold` is only planned when it saves at least 10 øre per held hour (was 1 øre): a hold is a bet on the
  forecast, and a gain of a few øre is not worth the risk if consumption turns out lower. Marginal holds in
  expensive hours disappear; holds in cheap hours with a real gain stay.
- The threshold is set with `POWERBUDDY_HOLD_MIN_GAIN_ORE`.

## 1.0.25 (2026-11-19)

### Changed
- New cost-optimal planner: dynamic programming over battery SOC minimises the real bill (spot, tariff, VAT,
  feed-in and battery wear) with the same model as the simulation in the chart.
- The battery runs `auto` when there is enough energy; `hold` is only planned when it saves money, so only in
  the day's cheap hours.
- The default requirement of at least 45 % battery at 17-21 is removed (it forced holds in expensive
  afternoon hours).
- The winter rule (the 4 cheapest hours plus 2 extra night hours) still applies, but an intraday replan no
  longer forces charging in the evening.
- Energy left at midnight is valued at the next day's cheapest price when it is known.
- Claude proposals are only used when they save at least 25 øre per day (`POWERBUDDY_CLAUDE_MIN_SAVING_ORE`);
  changes that save nothing are rejected.

## 1.0.24 (2026-11-10)

### Changed
- New versions are found much faster: the server checks GitHub every 2 minutes, and at most every 10 seconds
  when the menu is opened. An open dashboard checks every 3 minutes and when its tab becomes active again.
- The check uses conditional requests that do not count against GitHub's rate limit; if the limit is hit
  anyway, PowerBuddy waits until it resets.

## 1.0.23 (2026-11-10)

### Changed
- The self-update flow uses a PowerBuddy dialog instead of the browser's confirm/alert: it shows the version
  change, a link to the release notes and clear actions; failures and timeouts use the same dialog.

## 1.0.22 (2026-11-10)

### Changed
- With a Claude API key, Claude gets the same basis as the local planner: hourly network tariff, expected
  consumption and solar production, starting SOC, battery capacity, limits, efficiencies and wear cost, VAT,
  feed-in price, reserve window, the local plan with projected SOC and grid use, and up to 7 days of KPIs.
- Hours with manual or locked actions are only marked as locked. Telemetry, location, inverter addresses and
  keys are never sent.
- `POWERBUDDY_CLAUDE_SHARE_HOUSEHOLD_CONTEXT=false` sends only public spot prices and general rules.

## 1.0.21 (2026-11-09)

### Fixed
- The settings dialog scrolls on small screens while its header and close button stay visible, and the
  dashboard keeps its scroll position when the dialog closes. The scrollbar matches the dark theme.

## 1.0.20 (2026-11-09)

### Changed
- Claude proposals and the local plan are compared after the same processing and with the same snapshot of
  consumption, solar, starting SOC and tariffs. Safe parts of a proposal can be used when the whole proposal
  fails the local check; manual, locked and winter charge periods are protected.
- The simulation handles the rest of the day, partial periods, solar surplus and battery limits more precisely.
- The log and settings dialogs close only with their X button.

## 1.0.19 (2026-11-09)

### Fixed
- The update check caches GitHub's answer for 10 minutes and checks again when the menu opens.
- Status messages in Settings disappear after about 3.5 seconds; messages about running actions stay.

## 1.0.18 (2026-11-09)

### Fixed
- The Settings status message has its own box and is hidden when empty; shorter placeholder in the Claude key
  field once a key is saved.

## 1.0.17 (2026-11-09)

### Added
- Self-update: the menu shows the running version and, when a newer GitHub release exists, an update button
  that installs it and restarts the service.
- Optional Claude planning: a Claude API key in Settings or `.env` (`POWERBUDDY_CLAUDE_API_KEY`). Proposals are
  validated locally and fall back to the built-in planner. The fetch/plan buttons report on how many days the
  AI proposal was used.

## 1.0.16 (2026-10-24)

### Added
- Multi-hour edits: choose an end time in the planning dialog to apply one action to several whole hours, with
  a spinner while saving.

### Changed
- Full-battery protection: the active charge period (hour or half hour, manual or planned) becomes hold when
  the battery is full; later charge points are evaluated when they become active.
- Stripes mark every non-auto action, planned or manual.

### Fixed
- Internal Server Error on the dashboard on DST fall-back days (duplicate 02:00 hour in the price data).

## 1.0.15 (2026-10-24)

### Changed
- Choosing an action for a whole hour saves immediately; split half-hour choices still use the save button.
- Every planned action other than auto is shown with stripes.
- Full-battery charge conversion changes only the active period to hold.

### Fixed
- Internal Server Error on the dashboard on DST fall-back days.

## 1.0.14 (2026-10-20)

### Added
- Half-hour planning: each hour can hold one action or two different ones (first/second half).
- Dashboard languages: Danish, English and German (`POWERBUDDY_UI_LANGUAGE`, labels in `locales/*.json`).

### Changed
- Winter rule: the four cheapest charge slots plus two extra cheap slots in the night window are guaranteed.

## 1.0.13 (2026-09-21)

### Changed
- The Easee EV charger integration is replaced by Fronius Wattpilot Flex Pro status
  (`POWERBUDDY_WATTPILOT_*`).

## 1.0.12 (2026-09-01)

### Added
- Provisional (dummy) prices for tomorrow until the day-ahead prices are published; stale dummy prices are
  cleaned up when the real ones arrive.

## 1.0.11 (2026-08-31)

### Changed
- Reworked dashboard, price fetching and scheduler timing; log file path handling.

## 1.0.10 (2026-08-02)

### Changed
- Planner and planning sanity updates, including a fallback for manual planning while tomorrow's prices are
  still unpublished; dashboard update.

## 1.0.9 (2026-06-16)

### Changed
- The battery ETA only shows +1/+2 beyond 24 hours.
- Chart edge markers are only shown on desktop with more than 17 bars.

## 1.0.8 (2026-06-15)

### Changed
- BYD HVM power table adjusted (13.8 kWh: 6.80 kW, 16.6 kWh: 8.20 kW) and the detected battery capacity is used
  as is; dashboard and planner updates.

## 1.0.7 (2026-05-28)

### Added
- Overnight auto window: tuning for keeping `auto` overnight and choosing the cheapest night hours
  (`POWERBUDDY_OVERNIGHT_*`).

## 1.0.6 (2026-05-26)

### Changed
- Planner converts hold to auto when cheaper slots come before expensive ones; tunable with
  `POWERBUDDY_PRECHEAP_AUTO_CONVERT_MIN_DELTA_ORE`.

## 1.0.5 (2026-05-20)

### Changed
- The native dashboard serves its packaged CSS, JS and icons under `/powerbuddy/static`; price badges for
  cheapest/most expensive hours.
- The chart bars show only the current hour and forward.

## 1.0.3 (2026-04-20)

### Added
- Battery capacity is discovered at startup and mapped to BYD HVM power limits (`auto`).

### Changed
- SOC bounds are fixed in code; legacy env keys still work.
- Faster realtime data through inverter response caching.

## 1.0.2 (2026-04-18)

### Changed
- `/prices` and `/planning` follow all released future prices; future days are planned day by day from the
  previous day's projected SOC.

## 1.0.1 (2026-04-17)

### Changed
- A daily quality check after day-ahead publication refreshes tomorrow's plan automatically.
- Stronger planning sanity checks, multi-variant plan evaluation, and one price basis for the dashboard and the
  planner.

## 1.0.0 (2026-04-16)

- First stable release.
