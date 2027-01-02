def test_exit_policy_contract_normalized_in_frontend():
    html = open('static/index.html', 'r', encoding='utf-8').read()
    assert 'value="AUTO_TP_SL"' in html
    assert 'value="SETTLEMENT"' in html
    # old invalid backend value should not be the option value
    assert 'value="tp_sl"' not in html
    # normalize in readForm/fillForm
    assert "data.exit_policy = 'AUTO_TP_SL'" in html
    assert "(raw === 'SETTLEMENT') ? 'SETTLEMENT' : 'AUTO_TP_SL'" in html


def test_grid_layout_and_boll_linkage_and_log_dedupe():
    html = open('static/index.html', 'r', encoding='utf-8').read()
    # top-level full-width layout (no narrow side-biased container)
    assert 'max-width: 1500px' not in html
    assert 'max-width: none' in html
    assert 'width: 100%;' in html
    # grid anti-squeeze
    assert 'repeat(3, minmax(0, 1fr))' in html
    assert 'minmax(0,1fr)' in html
    assert '.grid > * { min-width: 0; width: 100%; max-width: 100%; }' in html
    assert '.grid-main > *, .col > * { min-width: 0; max-width: 100%; }' in html
    # hidden compat must not occupy grid track
    assert '#exitCompatHidden { display: none !important;' in html
    assert 'id="exitCompatHidden"' in html
    # no reverse lock on boll_enabled
    assert "bollEnabled.checked = false;" not in html
    assert "bollEnabled.checked = true;" not in html
    assert "bollMode.value = \"MID_FILTER\";" not in html
    # log dedupe / per-second cap
    assert "function renderLogs(s)" in html
    assert "_lastLogsRenderAt" in html
    assert "per-second cap" in html
    assert "_count" in html
    # 30/30 data-key contract present
    import re
    keys = re.findall(r'data-key="([a-zA-Z0-9_]+)"', html)
    assert len(keys) == 30
    assert len(set(keys)) == 30


def test_settlement_datetime_helper_orders_table_and_form_close():
    html = open('static/index.html', 'r', encoding='utf-8').read()
    # renderSettlementPositions calls fmtBjtDateTime; alias must be defined
    assert 'function fmtBjtDateTime(value, fallback)' in html
    assert 'return formatBjtDateTime(value, fallback);' in html
    # orders/settlement tables source badge should not be clipped: scrollable wrap + min widths
    assert 'id="ordersTableWrap" style="overflow-x:auto;"' in html
    assert 'id="settlementPositionsTableWrap" style="overflow-x:auto;"' in html
    assert 'class="trade-table orders-table"' in html
    assert 'class="trade-table settlement-table"' in html
    assert 'min-width:760px' in html and 'min-width:780px' in html
    assert '<col style="width:120px">' in html
    assert '.table-wrap { overflow-x: auto;' in html
    # single config form must be explicitly closed before layout container ends
    assert html.count('<form') == 1 and html.count('</form>') == 1


def test_config_form_validation_aligned_with_backend():
    html = open('static/index.html', 'r', encoding='utf-8').read()
    assert 'id="stop_minutes_left" data-key="stop_minutes_left" data-type="float" step="0.5" min="0.5" max="1440"' in html
    assert 'function validateConfigPayload(payload, merged)' in html
    assert 'stair_ladder 倍率必须严格递增' in html
    assert 'stop_minutes_left: [0.5, 1440]' in html
