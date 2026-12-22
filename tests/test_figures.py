from __future__ import annotations

from powerbuddy.dashboard_ui import render_dashboard_html, render_frame_html


def _dashboard() -> str:
	return render_dashboard_html(title="PB", icon_url="/i.png", favicon_url="/f.ico", apple_touch_icon_url="/a.png")


def test_the_key_figures_load_without_the_dashboard():
	html = render_frame_html("figures")
	assert '<html lang="da" class="embed-mode figures-mode">' in html
	assert 'id="pbNetStat"' in html and 'id="pbCharger"' in html and '<div class="hero-price">' in html
	assert "scripts/hero.js" in html and "window.PB_I18N=" in html
	assert "scripts/powerbuddy.js" not in html
	assert 'id="priceChart"' not in html and 'class="header"' not in html and "pbChargerModal" not in html
	assert "{{" not in html


def test_the_dashboard_and_the_key_figures_share_one_hero():
	dashboard = _dashboard()
	assert 'id="pbNetStat"' in dashboard and 'id="priceChart"' in dashboard
	assert dashboard.index("scripts/hero.js") < dashboard.index("scripts/powerbuddy.js")


def test_the_flow_is_a_light_page_measured_by_one_element():
	html = render_frame_html("flow")
	assert '<div class="pb-flow">' in html and 'class="pb-flow-drawing"' in html and '<div class="hero-price">' in html
	assert "scripts/hero.js" in html and "css/flow.css" in html
	assert "scripts/powerbuddy.js" not in html and "css/powerbuddy.css" not in html
	assert 'class="header"' not in html and "{{" not in html


def test_other_modes_show_the_whole_dashboard():
	assert render_frame_html("embed") is None and render_frame_html("") is None
