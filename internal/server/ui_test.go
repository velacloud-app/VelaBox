package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func extractUIParts(t *testing.T) (htmlDoc, markup, script string) {
	t.Helper()
	htmlDoc = string(indexHTML)
	if len(htmlDoc) == 0 {
		t.Fatal("embedded indexHTML is empty")
	}
	start := strings.Index(htmlDoc, "<script>")
	end := strings.LastIndex(htmlDoc, "</script>")
	if start < 0 || end <= start {
		t.Fatal("could not locate <script>...</script> in index.html")
	}
	markup = htmlDoc[:start]
	script = htmlDoc[start+len("<script>") : end]
	return htmlDoc, markup, script
}

func TestUIEmbeddedHTMLStructure(t *testing.T) {
	htmlDoc, markup, script := extractUIParts(t)
	if !strings.HasPrefix(strings.TrimSpace(htmlDoc), "<!DOCTYPE html>") {
		t.Error("index.html should start with <!DOCTYPE html>")
	}
	if strings.Count(htmlDoc, "<script>") != 1 || strings.Count(htmlDoc, "</script>") != 1 {
		t.Errorf("expected exactly 1 inline <script> block, got open=%d close=%d",
			strings.Count(htmlDoc, "<script>"), strings.Count(htmlDoc, "</script>"))
	}
	if len(strings.TrimSpace(script)) == 0 {
		t.Error("inline <script> block is empty")
	}

	// Verify no duplicate HTML id="..." attributes.
	idRe := regexp.MustCompile(`\bid="([^"]+)"`)
	seen := make(map[string]int)
	for _, m := range idRe.FindAllStringSubmatch(markup, -1) {
		seen[m[1]]++
		if seen[m[1]] > 1 {
			t.Errorf("duplicate HTML element id=%q", m[1])
		}
	}
	if len(seen) < 100 {
		t.Errorf("unexpectedly low number of HTML IDs: %d", len(seen))
	}

	// Verify 我的订阅 state filter excludes completed subscriptions.
	selStart := strings.Index(markup, `id="sub-state-filter"`)
	if selStart < 0 {
		t.Fatal("missing sub-state-filter select")
	}
	selEnd := strings.Index(markup[selStart:], "</select>")
	if selEnd < 0 {
		t.Fatal("unterminated sub-state-filter select")
	}
	subFilterHTML := markup[selStart : selStart+selEnd]
	if !strings.Contains(subFilterHTML, `value="unfinished"`) {
		t.Errorf("sub-state-filter should default to unfinished option: %s", subFilterHTML)
	}
	if strings.Contains(subFilterHTML, `value="completed"`) {
		t.Errorf("sub-state-filter must not include completed option: %s", subFilterHTML)
	}
}

func TestUIJavaScriptSyntax(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node binary not found in PATH; skipping JS syntax check")
	}
	_, _, script := extractUIParts(t)
	tmpFile := filepath.Join(t.TempDir(), "velabox_ui.js")
	if err := os.WriteFile(tmpFile, []byte(script), 0o600); err != nil {
		t.Fatalf("write temp js: %v", err)
	}
	cmd := exec.Command(nodeBin, "--check", tmpFile)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("node --check failed: %v\n%s", err, string(out))
	}
}

func TestUIDOMIDIntegrity(t *testing.T) {
	_, markup, script := extractUIParts(t)

	idRe := regexp.MustCompile(`\bid="([^"]+)"`)
	htmlIDs := make(map[string]bool)
	for _, m := range idRe.FindAllStringSubmatch(markup, -1) {
		htmlIDs[m[1]] = true
	}

	// Match static ID lookups like getElementById('foo'), setV('bar', ...), getV('baz'), openModal('x').
	// Note: require ')' or ',' after closing quote so dynamic prefix concatenations ('mt-pane-' + s) are excluded.
	refRe := regexp.MustCompile(`\b(?:getElementById|setV|setC|getV|getN|getI|getC|openModal|closeModal)\('([a-zA-Z0-9_-]+)'\s*[,)]`)
	missing := make(map[string]bool)
	for _, m := range refRe.FindAllStringSubmatch(script, -1) {
		id := m[1]
		if !htmlIDs[id] {
			missing[id] = true
		}
	}
	for id := range missing {
		t.Errorf("JS references missing DOM id=%q", id)
	}

	// Verify all dynamically composed pane IDs exist.
	dynamicIDs := []string{
		"tab-dashboard", "tab-cinema", "tab-mteam", "tab-qb", "tab-subscribe", "tab-emby", "tab-ai", "tab-logs", "tab-config",
		"cinema-pane-home", "cinema-pane-library", "cinema-pane-collections", "cinema-pane-connect",
		"mt-pane-search", "mt-pane-tasks", "mt-pane-torrents",
		"sub-pane-list", "sub-pane-unavailable", "sub-pane-history", "sub-pane-douban",
		"emby-sub-unrecognized", "emby-sub-missing", "ai-sub-subcheck", "emby-sub-education", "emby-sub-records",
		"cfg-panel-server", "cfg-panel-update", "cfg-panel-media", "cfg-panel-storage",
		"cfg-panel-mteam", "cfg-panel-qb", "cfg-panel-douban",
		"cfg-panel-emby", "cfg-panel-ai", "cfg-panel-brush", "cfg-panel-json",
	}
	for _, id := range dynamicIDs {
		if !htmlIDs[id] {
			t.Errorf("expected dynamic target element id=%q in HTML", id)
		}
	}
}

func TestUIInlineEventHandlersDefined(t *testing.T) {
	_, markup, script := extractUIParts(t)

	fnDefRe := regexp.MustCompile(`(?:async\s+)?function\s+([a-zA-Z_$][a-zA-Z0-9_$]*)\s*\(`)
	defined := make(map[string]bool)
	for _, m := range fnDefRe.FindAllStringSubmatch(script, -1) {
		defined[m[1]] = true
	}

	builtins := map[string]bool{
		"if": true, "confirm": true, "prompt": true, "alert": true,
		"document": true, "event": true, "window": true,
	}

	attrRe := regexp.MustCompile(`\bon(?:click|change|input|keydown)="([^"]+)"`)
	callRe := regexp.MustCompile(`(?:^|[;)\s])([a-zA-Z_$][a-zA-Z0-9_$]*)\s*\(`)

	for label, src := range map[string]string{"HTML": markup, "JS template": script} {
		for _, attr := range attrRe.FindAllStringSubmatch(src, -1) {
			expr := attr[1]
			for _, call := range callRe.FindAllStringSubmatch(expr, -1) {
				fn := call[1]
				if builtins[fn] {
					continue
				}
				if !defined[fn] {
					t.Errorf("undefined inline handler %q in %s attribute: %q", fn, label, expr)
				}
			}
		}
	}

	// Ensure modal backdrops no longer use raw onclick="if(event.target===this)closeModal..."
	if strings.Contains(markup, "if(event.target===this)closeModal") {
		t.Error("modal backdrop still uses raw onclick close (vulnerable to drag-out text selection close)")
	}
}

func TestUIContractInvariants(t *testing.T) {
	htmlDoc, markup, script := extractUIParts(t)

	// [C1] loadQBStatus must read transfer_info, never st.transfer.
	if !strings.Contains(script, "st.transfer_info") {
		t.Error("[C1] loadQBStatus should use st.transfer_info")
	}
	badTransferRe := regexp.MustCompile(`\bst\.transfer\b`)
	if badTransferRe.MatchString(script) {
		t.Error("[C1] found legacy st.transfer reference in script")
	}

	// [C2] Config guard + disabled save button.
	if !strings.Contains(markup, `id="cfg-save-btn" onclick="saveConfig()" disabled`) {
		t.Error("[C2] #cfg-save-btn must start disabled before config loads")
	}
	if !strings.Contains(script, "配置尚未加载，请先点击「重新加载」") {
		t.Error("[C2] missing guard error message when !state.configObj")
	}

	// [C3] API key synchronization after config save.
	if !strings.Contains(script, "payload?.server?.api_key") {
		t.Error("[C3] saveConfig should capture payload?.server?.api_key before PUT")
	}

	// [H1 + H2] Index-based qB controls, recheck, delete_files, force retry.
	if strings.Contains(script, "controlQB('${esc(") {
		t.Error("[H1] inline hash string interpolation in controlQB onclick must be removed")
	}
	for _, needle := range []string{
		"controlQBByIdx(${idx},'resume')",
		"controlQBByIdx(${idx},'pause')",
		"controlQBByIdx(${idx},'recheck')",
		"controlQBByIdx(${idx},'delete',false)",
		"controlQBByIdx(${idx},'delete',true)",
		"该种子受防误删保护（尚未入库媒体库），确定要强制删除吗？",
	} {
		if !strings.Contains(script, needle) {
			t.Errorf("[H1/H2] expected %q in script", needle)
		}
	}

	// [H3] quickAction array handling + activeTab refresh.
	if !strings.Contains(script, "Array.isArray(res)") {
		t.Error("[H3] quickAction must handle Array.isArray(res)")
	}
	if !strings.Contains(script, "state.activeTab !== 'dashboard'") {
		t.Error("[H3] quickAction must refresh active tab when not on dashboard")
	}

	// [H4] Config saving lock & sidebar bidirectional sync.
	if !strings.Contains(script, "configSaving") {
		t.Error("[H4] missing state.configSaving serialization lock")
	}
	if !strings.Contains(script, "syncSidebarTogglesFromConfig") {
		t.Error("[H4] missing bidirectional sidebar toggle sync helper")
	}

	// [H5 + M10] CSS switch & span-2 layout.
	if strings.Contains(markup, "rp-switch rp-field") {
		t.Error("[H5] found broken 'rp-switch rp-field' class combination in HTML")
	}
	if !strings.Contains(htmlDoc, ".span-2 { grid-column: 1 / -1; }") {
		t.Error("[H5] .span-2 must span full grid width (1 / -1)")
	}
	if !strings.Contains(htmlDoc, "position: relative;\n      display: inline-flex;\n      flex-direction: row;") {
		t.Error("[H5] .rp-switch must set position: relative and flex-direction: row")
	}

	// [H6] searchMTeamFromCmd resets subtab and page.
	if !strings.Contains(script, "switchMTeamSub('search')") {
		t.Error("[H6] searchMTeamFromCmd must switch to 'search' subtab")
	}

	// [H7] Reset qb-add-modal.
	if !strings.Contains(script, "function resetQBAddModal()") {
		t.Error("[H7] missing resetQBAddModal()")
	}

	// [H8] Prevent 401 toast storm & avoid wiping open apikey-modal.
	if !strings.Contains(script, "state.authPrompted") {
		t.Error("[H8] missing state.authPrompted guard")
	}
	if !strings.Contains(script, "!el.classList.contains('open')") {
		t.Error("[H8] openModal('apikey-modal') must not overwrite input when already open")
	}

	// [M1] Clipboard fallback.
	if !strings.Contains(script, ".catch(() => prompt('请复制大包 RSS 链接:', url))") {
		t.Error("[M1] copyLargePackRSS must catch clipboard writeText rejection")
	}

	// [M2] Deduplicated brush stats rendering.
	if !strings.Contains(script, "function renderBrushStats(st)") {
		t.Error("[M2] missing extracted renderBrushStats(st)")
	}
	if strings.Contains(script, "if (sub === 'tasks') { loadBrushStats(); loadBrushTasks(); }") {
		t.Error("[M2] switchMTeamSub('tasks') still double-fetches /api/v1/brush/stats")
	}

	// [M3] Integer input attributes and Math.trunc.
	if !strings.Contains(markup, `id="br-torrent-task-id" placeholder="按任务ID筛选" min="1" step="1"`) {
		t.Error("[M3] #br-torrent-task-id must have min='1' step='1'")
	}
	if !strings.Contains(markup, `id="cfg-br-interval" step="1" min="60"`) {
		t.Error("[M3] #cfg-br-interval must have step='1' min='60'")
	}
	if strings.Count(script, "Math.trunc") < 10 {
		t.Errorf("[M3] expected Math.trunc for integer fields across searchMTeam/saveBrushTask/saveSubscription/collectConfigFromForm, found %d", strings.Count(script, "Math.trunc"))
	}

	// [M7] loadLargePacks summary & page reset.
	if !strings.Contains(markup, `id="mt-keyword"`) || !strings.Contains(markup, `oninput="resetMTeamPage()"`) {
		t.Error("[M7] #mt-keyword and #mt-cats must reset #mt-page on input")
	}

	// [M8 + M9] Episode formatting, non-media analysis, quarantine/message/unknown/organize_error.
	for _, needle := range []string{
		"function formatEpisodeTag(",
		"a.is_media === false",
		"a.reason",
		"r.quarantine_path",
		"未识别 ${res.unknown || 0}",
		"t.organize_error",
	} {
		if !strings.Contains(script, needle) {
			t.Errorf("[M8/M9] expected %q in script", needle)
		}
	}

	// [M11 + M13 + M14 + L1-L9 + AutoUpdate Audit] Search/filter controls, themes, segmented overflow, Enter handlers, update UX polish.
	for _, needle := range []string{
		`id="emby-item-q"`,
		`id="qb-filter-state"`,
		`id="modal-apikey-input" placeholder="输入 API Key（无鉴权可留空）" onkeydown="if(event.key==='Enter')saveApiKeyModal()"`,
		`id="qb-filter-cat" placeholder="分类" style="width:100px;" onkeydown="if(event.key==='Enter')loadQBTorrents()"`,
		`id="org-parent" placeholder="例如：诛仙 第四季" onkeydown="if(event.key==='Enter')analyzePreview()"`,
		"--rp-logo-dark: #89b4fa;",
		"overflow-x: auto;",
		"viewBox='0%200%2032%2032'",
		`<path fill="var(--rp-logo-bright)" d="M256 250 L394 177 L394 335 L256 408 Z"/>`,
		"width: 22px;",
		"--rp-on-notice: #1f1708;",
		"text-decoration: none;",
		"max-height: 220px;",
		`id="mobile-hub-update-dot"`,
		`data-nav="settings"`,
		`id="upd-confirm-modal"`,
		`id="cfg-upd-feedurl" placeholder="https://download.velacloud.app/velabox/latest.json" readonly`,
	} {
		if !strings.Contains(htmlDoc, needle) {
			t.Errorf("[M11-L9/AutoUpdate] expected %q in index.html", needle)
		}
	}
	if strings.Count(htmlDoc, "--rp-underlay: rgba(0, 0, 0, 0.58);") < 2 {
		t.Error("[AutoUpdate] expected dark underlay/shadow tokens in both vela and catppuccin dark palettes")
	}

	// [Branding] Ensure visible HTML text, user-facing HTML attributes, and user-facing JS copy contain ZERO legacy "Emby" branding.
	styleRe := regexp.MustCompile(`(?is)<style\b[^>]*>.*?</style>`)
	commentRe := regexp.MustCompile(`(?s)<!--.*?-->`)
	tagRe := regexp.MustCompile(`<[^>]+>`)
	markupNoStyleOrComments := commentRe.ReplaceAllString(styleRe.ReplaceAllString(markup, ""), "")
	visibleText := tagRe.ReplaceAllString(markupNoStyleOrComments, "\n")
	if strings.Contains(strings.ToLower(visibleText), "emby") {
		for _, line := range strings.Split(visibleText, "\n") {
			if strings.Contains(strings.ToLower(line), "emby") {
				t.Errorf("[Branding] found legacy Emby text in visible HTML markup: %q", strings.TrimSpace(line))
			}
		}
	}
	userAttrRe := regexp.MustCompile(`(?i)\b(?:title|placeholder|alt|aria-label)="([^"]*)"`)
	for _, m := range userAttrRe.FindAllStringSubmatch(markupNoStyleOrComments, -1) {
		if strings.Contains(strings.ToLower(m[1]), "emby") {
			t.Errorf("[Branding] found legacy Emby text in user-facing HTML attribute %s", m[0])
		}
	}
	standaloneEmbyRe := regexp.MustCompile(`\bEmby\b`)
	for i, line := range strings.Split(script, "\n") {
		if standaloneEmbyRe.MatchString(line) {
			t.Errorf("[Branding] found legacy standalone 'Emby' in script line %d: %s", i+1, strings.TrimSpace(line))
		}
	}
	for _, needle := range []string{
		"VelaBox 媒体库索引",
		"TMDB 与外部兼容",
		"TMDB 元数据与刮削配置",
		"外部媒体服务兼容桥接",
		"triggerMediaScanFromAnywhere(false)",
		"emby: '外部兼容桥接'",
		"#cmd-modal { z-index: 120; }",
		"rp-mobile-cmd-btn",
		"handleCmdInputKeydown(event)",
		"pausedDL/stoppedDL",
		"pausedUP/stoppedUP",
		`<option value="Video">教育 / 视频</option>`,
		`<option value="rc">rc (候选版)</option>`,
		`<option value="nightly">nightly (每日构建)</option>`,
		`id="cfg-srv-port" step="1" min="1" max="65535"`,
		`id="cfg-sg-target" step="0.5" min="50" max="98"`,
		`id="audit-edu-checkall"`,
		`id="audit-edu-sel-cnt"`,
		`onclick="testMTeamFromConfig()"`,
		`onclick="loadCinemaCapabilities(true)"`,
	} {
		if !strings.Contains(htmlDoc, needle) {
			t.Errorf("[Branding/Audit4] expected %q in index.html", needle)
		}
	}
}

func TestUIJavaScriptBehavior(t *testing.T) {
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node binary not found in PATH; skipping JS behavioral tests")
	}
	_, markup, script := extractUIParts(t)

	// Extract all element IDs from markup so our mock DOM pre-populates every element referenced by index.html.
	idRe := regexp.MustCompile(`\bid="([^"]+)"`)
	var ids []string
	for _, m := range idRe.FindAllStringSubmatch(markup, -1) {
		ids = append(ids, m[1])
	}

	harness := `
const assert = require('assert');
const vm = require('vm');
const fs = require('fs');

const allIds = ` + toJSStringArray(ids) + `;
const scriptSrc = fs.readFileSync(process.argv[2], 'utf8');

function makeClassList(initial = []) {
  const set = new Set(initial);
  return {
    add: (...c) => c.forEach(x => set.add(x)),
    remove: (...c) => c.forEach(x => set.delete(x)),
    contains: (c) => set.has(c),
    toggle: (c, force) => {
      if (force === undefined) { if (set.has(c)) set.delete(c); else set.add(c); }
      else if (force) set.add(c);
      else set.delete(c);
    }
  };
}

function makeEl(id) {
  const attrs = {};
  const listeners = {};
  return {
    id,
    value: '',
    checked: false,
    disabled: false,
    textContent: '',
    innerHTML: '',
    title: '',
    className: '',
    style: {},
    dataset: {},
    children: [],
    offsetLeft: 0,
    offsetWidth: 50,
    offsetHeight: 32,
    scrollTop: 0,
    classList: makeClassList(),
    setAttribute: (k, v) => { attrs[k] = String(v); },
    getAttribute: (k) => attrs[k] ?? null,
    appendChild: (c) => { return c; },
    remove: () => {},
    focus: () => {},
    closest: () => null,
    querySelector: () => null,
    querySelectorAll: () => [],
    getBoundingClientRect: () => ({ top: 0, left: 0, width: 100, height: 32 }),
    addEventListener: (ev, fn) => { (listeners[ev] = listeners[ev] || []).push(fn); },
    _listeners: listeners,
    _attrs: attrs
  };
}

const elements = {};
for (const id of allIds) elements[id] = makeEl(id);
elements['cfg-save-btn'].disabled = true;
elements['mt-page'].value = '1';
elements['org-dry-run'].checked = true;

const toasts = [];
elements['toast-container'].appendChild = (el) => { toasts.push({ text: el.textContent, cls: el.className }); };

const storage = new Map();
const localStorage = {
  getItem: (k) => storage.has(k) ? storage.get(k) : null,
  setItem: (k, v) => storage.set(k, String(v)),
  removeItem: (k) => storage.delete(k)
};

const docListeners = {};
const document = {
  hidden: false,
  documentElement: { setAttribute: () => {} },
  getElementById: (id) => elements[id] || null,
  createElement: (tag) => makeEl(tag),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: (ev, fn) => { (docListeners[ev] = docListeners[ev] || []).push(fn); }
};

let nextTimerId = 1;
const activeTimers = new Map();
function mockSetTimeout(fn, delay) {
  const id = nextTimerId++;
  activeTimers.set(id, { fn, delay });
  return id;
}
function mockClearTimeout(id) {
  activeTimers.delete(id);
}

let fetchHandler = async (url, opts) => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) });
const fetchCalls = [];
async function fetch(url, opts) {
  fetchCalls.push({ url, opts });
  return fetchHandler(url, opts);
}

const confirmResponses = [];
const confirmPrompts = [];
function confirm(msg) {
  confirmPrompts.push(msg);
  return confirmResponses.length ? confirmResponses.shift() : true;
}

const promptCalls = [];
function prompt(msg, val) {
  promptCalls.push({ msg, val });
  return val;
}

let clipboardShouldReject = false;
const navigator = {
  clipboard: {
    writeText: (txt) => clipboardShouldReject ? Promise.reject(new Error('denied')) : Promise.resolve()
  }
};

const ctx = {
  console, Math, Number, String, Array, Object, Boolean, Date, JSON, Error, RegExp, Promise,
  URLSearchParams, encodeURIComponent,
  setTimeout: mockSetTimeout,
  clearTimeout: mockClearTimeout,
  requestAnimationFrame: () => 0,
  document,
  localStorage,
  location: { origin: 'http://localhost:3000' },
  window: {
    matchMedia: () => ({ matches: false }),
    addEventListener: () => {}
  },
  navigator,
  fetch,
  confirm,
  prompt
};
vm.createContext(ctx);
vm.runInContext(scriptSrc, ctx);
const state = vm.runInContext('state', ctx);

(async () => {
  // Helper to reset recorded calls & toasts
  const resetLogs = () => { toasts.length = 0; fetchCalls.length = 0; confirmPrompts.length = 0; promptCalls.length = 0; };

  // 1. [C1] loadQBStatus reads transfer_info
  resetLogs();
  fetchHandler = async () => ({
    ok: true, status: 200,
    text: async () => JSON.stringify({
      code: 0,
      data: { version: 'v4.6', transfer_info: { dl_info_speed: 2048, up_info_speed: 1048576 }, counts: { downloading: 1, seeding: 2, total: 5 } }
    })
  });
  await ctx.loadQBStatus();
  assert.strictEqual(elements['qb-tele-dl'].textContent, '2.00 KB/s', 'C1 dl speed');
  assert.strictEqual(elements['qb-tele-up'].textContent, '1.00 MB/s', 'C1 up speed');
  assert.strictEqual(elements['qb-tele-cnt'].textContent, '3 / 5', 'C1 counts');

  // 2. [C2] saveConfig & switchCfgPanel('json') blocked when !state.configObj
  resetLogs();
  state.configObj = null;
  ctx.syncConfigSaveBtn();
  assert.strictEqual(elements['cfg-save-btn'].disabled, true, 'C2 save button disabled');
  ctx.switchCfgPanel('json');
  assert.strictEqual(state.cfgPanel, 'server', 'C2 refused switch to json');
  assert(toasts.some(x => x.text.includes('配置尚未加载')), 'C2 toast on switchCfgPanel');
  resetLogs();
  await ctx.saveConfig();
  assert.strictEqual(fetchCalls.length, 0, 'C2 saveConfig must not send PUT');
  assert(toasts.some(x => x.text.includes('配置尚未加载')), 'C2 toast on saveConfig');

  // 3. [C3] saveConfig syncs apiKey (set, keep on ***, clear on "")
  resetLogs();
  state.configObj = { server: { host: '0.0.0.0', port: 3000, api_key: '***' }, brush: { enabled: true }, organizer: { qb_completed_sync_enabled: false } };
  ctx.fillConfigForm(state.configObj);
  ctx.syncConfigSaveBtn();
  elements['cfg-srv-apikey'].value = 'secret-new';
  elements['cfg-srv-port'].value = '3000.9';
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/config' && opts.method === 'PUT') {
      const sent = JSON.parse(opts.body);
      assert.strictEqual(sent.server.port, 3000, 'M3 port truncated');
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: Object.assign({}, sent, { server: Object.assign({}, sent.server, { api_key: '***' }) }) }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { modules: { brush: true }, brush: { active_tasks: 2 }, organizer: { qb_auto_organize: false } } }) };
  };
  await ctx.saveConfig();
  assert.strictEqual(state.apiKey, 'secret-new', 'C3 updated state.apiKey');
  assert.strictEqual(localStorage.getItem('velabox_api_key'), 'secret-new', 'C3 updated localStorage');
  // Submit with '***' preserves existing key
  elements['cfg-srv-apikey'].value = '***';
  await ctx.saveConfig();
  assert.strictEqual(state.apiKey, 'secret-new', 'C3 *** preserves apiKey');
  // Submit with '' clears key
  elements['cfg-srv-apikey'].value = '';
  await ctx.saveConfig();
  assert.strictEqual(state.apiKey, '', 'C3 empty clears state.apiKey');
  assert.strictEqual(localStorage.getItem('velabox_api_key'), null, 'C3 empty removes localStorage key');

  // 4. [H1 + H2] loadQBTorrents stores qbTorrents, index-based controlQBByIdx, protected force retry
  resetLogs();
  const weirdHash = "abc'\"\\123";
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/qb/torrents?')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [{ hash: weirdHash, name: 'Test', state: 'downloading', progress: 0.5, dlspeed: 0, upspeed: 0, ratio: 1, size: 100 }] }) };
    }
    if (url.includes('/delete')) {
      const b = JSON.parse(opts.body);
      if (!b.force) {
        return { ok: false, status: 502, text: async () => JSON.stringify({ code: 502, message: 'torrent is protected from deletion' }) };
      }
      assert.strictEqual(b.delete_files, true, 'H2 delete_files preserved on force retry');
      assert.strictEqual(b.force, true, 'H2 force true on retry');
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  elements['qb-filter-state'].value = 'downloading';
  await ctx.loadQBTorrents();
  assert(fetchCalls[0].url.includes('state=downloading'), 'M11 state filter sent');
  assert(!elements['qb-torrents-body'].innerHTML.includes(weirdHash), 'H1 hash not interpolated into HTML onclick');
  assert(elements['qb-torrents-body'].innerHTML.includes("controlQBByIdx(0,'recheck')"), 'H2 recheck button rendered');
  assert(elements['qb-torrents-body'].innerHTML.includes("controlQBByIdx(0,'delete',true)"), 'H2 delete with files rendered');
  confirmResponses.push(true, true); // 1st: delete confirm, 2nd: force protected confirm
  await ctx.controlQBByIdx(0, 'delete', true);
  assert.strictEqual(confirmPrompts.length, 2, 'H2 prompted twice for protected torrent');
  assert(confirmPrompts[1].includes('防误删保护'), 'H2 protected prompt shown');
  assert(fetchCalls.some(c => c.url === '/api/v1/qb/status'), 'M6 controlQB refreshed loadQBStatus');

  // 5. [H3] quickAction handles array response
  resetLogs();
  state.activeTab = 'subscribe';
  fetchHandler = async (url) => {
    if (url === '/api/v1/subscriptions/search-all') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: [
            { status: 'downloaded', downloaded: 2 },
            { status: 'no_match', downloaded: 0 },
            { status: 'error', downloaded: 0 }
          ]
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.quickAction('/api/v1/subscriptions/search-all', '全部订阅搜种完成');
  assert(elements['dash-action-result'].innerHTML.includes('总数: <strong>3</strong>'), 'H3 array total');
  assert(elements['dash-action-result'].innerHTML.includes('已推送: <strong>2</strong>'), 'H3 array pushed');
  assert(elements['dash-action-result'].innerHTML.includes('异常: <strong>1</strong>'), 'H3 array errors');
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/subscriptions')), 'H3 refreshed active tab');

  // 6. [H4] toggleSidebarFlag serializes via configSaving, syncs configObj/form/json, and loadDashboard shows 已暂停
  resetLogs();
  let resolveSlowGet;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/config' && (!opts || !opts.method || opts.method === 'GET')) {
      await new Promise(r => { resolveSlowGet = r; });
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { brush: { enabled: false }, organizer: { qb_completed_sync_enabled: true } } }) };
    }
    if (url === '/api/v1/config' && opts.method === 'PUT') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: JSON.parse(opts.body) }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { modules: { brush: true }, brush: { active_tasks: 1 }, organizer: { qb_auto_organize: true } } }) };
  };
  const p1 = ctx.toggleSidebarFlag('brush');
  const p2 = ctx.toggleSidebarFlag('organizer'); // should be dropped by configSaving lock
  resolveSlowGet();
  await Promise.all([p1, p2]);
  assert.strictEqual(fetchCalls.filter(c => c.url === '/api/v1/config' && c.opts && c.opts.method === 'PUT').length, 1, 'H4 configSaving serialized rapid toggle clicks');
  assert.strictEqual(state.configObj.brush.enabled, true, 'H4 configObj updated');
  assert.strictEqual(elements['cfg-br-enabled'].checked, true, 'H4 config form synced');
  assert(elements['cfg-json-text'].value.includes('"enabled": true'), 'H4 config json synced');

  resetLogs();
  elements['nav-qb-cnt'].textContent = '9';
  fetchHandler = async () => ({
    ok: true, status: 200,
    text: async () => JSON.stringify({
      code: 0,
      data: {
        uptime_sec: 120,
        modules: { brush: false },
        brush: { active_tasks: 0, task_count: 1 },
        qb: { connected: false, error: 'connection refused' },
        emby: { connected: false, error: 'bad api key' },
        organizer: { qb_auto_organize: false }
      }
    })
  });
  await ctx.loadDashboard();
  assert.strictEqual(elements['quick-brush-sub'].textContent, '已暂停', 'H4 !mods.brush shows 已暂停');
  assert.strictEqual(elements['stat-qb-meta'].textContent, 'connection refused', 'L dashboard qb error');
  assert.strictEqual(elements['stat-emby-meta'].textContent, 'bad api key', 'L dashboard emby error');
  assert.strictEqual(elements['nav-qb-cnt'].textContent, '0', 'L nav-qb-cnt reset on disconnect');

  // 7. [H6] searchMTeamFromCmd switches to search subtab and resets mt-page to 1
  resetLogs();
  state.mteamSub = 'tasks';
  elements['mt-page'].value = '5';
  elements['cmd-input'].value = 'Dune';
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { items: [], total: 0 } }) });
  ctx.searchMTeamFromCmd();
  await new Promise(r => setImmediate(r));
  assert.strictEqual(state.mteamSub, 'search', 'H6 switched to search subtab');
  assert.strictEqual(elements['mt-page'].value, '1', 'H6 reset mt-page to 1');
  assert.strictEqual(elements['mt-keyword'].value, 'Dune', 'H6 keyword filled');

  // 8. [H7] openModal('qb-add-modal') resets fields
  elements['qb-add-url'].value = 'magnet:?dirty';
  elements['qb-add-title'].value = 'Dirty';
  elements['qb-add-type'].value = 'anime';
  elements['qb-add-brush'].checked = true;
  ctx.openModal('qb-add-modal');
  assert.strictEqual(elements['qb-add-url'].value, '', 'H7 url reset');
  assert.strictEqual(elements['qb-add-title'].value, '', 'H7 title reset');
  assert.strictEqual(elements['qb-add-type'].value, 'movie', 'H7 type reset');
  assert.strictEqual(elements['qb-add-brush'].checked, false, 'H7 brush reset');

  // 9. [H8] Parallel 401s emit only 1 auth toast and do not overwrite open apikey input
  resetLogs();
  state.authPrompted = false;
  elements['apikey-modal'].classList.remove('open');
  fetchHandler = async () => ({ ok: false, status: 401, text: async () => JSON.stringify({ code: 401, message: 'unauthorized' }) });
  await Promise.allSettled([
    ctx.loadDashboard(),
    ctx.loadBrushTasks(),
    ctx.loadSubscriptions(),
    ctx.loadOrganizeRecords(),
    ctx.loadConfig(),
    ctx.loadQBTasks()
  ]);
  assert.strictEqual(toasts.length, 1, 'H8 only 1 auth toast across 6 parallel 401s, got: ' + JSON.stringify(toasts));
  elements['modal-apikey-input'].value = 'user-typing';
  ctx.openModal('apikey-modal');
  assert.strictEqual(elements['modal-apikey-input'].value, 'user-typing', 'H8 openModal does not wipe open apikey input');
  ctx.closeModal('apikey-modal');
  assert.strictEqual(state.authPrompted, false, 'H8 closeModal resets authPrompted');

  // 10. [M1] copyLargePackRSS clipboard rejection falls back to prompt
  resetLogs();
  clipboardShouldReject = true;
  ctx.copyLargePackRSS();
  await new Promise(r => setImmediate(r));
  assert.strictEqual(promptCalls.length, 1, 'M1 clipboard catch fallback to prompt');

  // 11. [M2] switchMTeamSub('tasks') fetches /api/v1/brush/stats only ONCE
  resetLogs();
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) });
  ctx.switchMTeamSub('tasks');
  await new Promise(r => setImmediate(r));
  assert.strictEqual(fetchCalls.filter(c => c.url === '/api/v1/brush/stats').length, 1, 'M2 brush/stats fetched exactly once');

  // 11b. loadBrushTasks renders task list immediately even while /api/v1/brush/stats is still pending
  resetLogs();
  let resolveSlowStats;
  elements['br-tasks-body'].innerHTML = '';
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/brush/stats')) {
      return await new Promise(r => { resolveSlowStats = r; });
    }
    if (url.startsWith('/api/v1/brush/tasks')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [{ id: 7, name: 'FastTask', source_type: 'mteam_large_pack', state: 'Y', rule: {} }] }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.loadBrushTasks();
  assert(elements['br-tasks-body'].innerHTML.includes('FastTask'), 'loadBrushTasks must render tasks immediately before /api/v1/brush/stats resolves');
  assert.strictEqual(typeof resolveSlowStats, 'function', 'brush/stats request should have been initiated in parallel');
  resolveSlowStats({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { qb_connected: true, live_upload_speed: 2048, tasks: [{ task_id: 7, active_count: 3, live_upload_speed: 2048 }] } }) });
  await new Promise(r => setImmediate(r));
  assert(elements['br-tasks-body'].innerHTML.includes('活跃 3'), 'brush/stats resolution should progressively enrich rendered task row');

  // 12. [M5] Partial errors surfaced in runBrushTask, searchOneSub, loadEmbyItems
  resetLogs();
  fetchHandler = async (url) => {
    if (url.includes('/brush/tasks/1/run')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { fetched: 5, added: 1, errors: ['qb timeout'] } }) };
    }
    if (url.includes('/subscriptions/2/search')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { status: 'error', message: 'mteam 502' } }) };
    }
    if (url.startsWith('/api/v1/emby/items')) {
      return { ok: false, status: 500, text: async () => JSON.stringify({ code: 500, message: 'db error' }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.runBrushTask(1);
  assert(toasts.some(x => x.cls.includes('warn') && x.text.includes('qb timeout')), 'M5 runBrushTask surfaces errors');
  resetLogs();
  await ctx.searchOneSub(2);
  assert(toasts.some(x => x.cls.includes('err') && x.text.includes('mteam 502')), 'M5 searchOneSub error toast');
  resetLogs();
  await ctx.loadEmbyItems();
  assert(elements['emby-items-body'].innerHTML.includes('加载媒体库索引失败'), 'M5 loadEmbyItems renders error');
  assert(toasts.some(x => x.cls.includes('err')), 'M5 loadEmbyItems toasts error');

  // 13. [M8 + M9] formatEpisodeTag, analyzePreview, loadOrganizeRecords, runOrganize, loadQBTasks
  assert.strictEqual(ctx.formatEpisodeTag(1, 0, 0), 'S01', 'M8 omits E00');
  assert.strictEqual(ctx.formatEpisodeTag(2, 1, 2), 'S02E01-E02', 'M8 range E01-E02');
  assert.strictEqual(ctx.formatEpisodeTag(0, 0, 0), '', 'M8 empty when 0');
  resetLogs();
  elements['org-filename'].value = 'Sample.mkv';
  fetchHandler = async () => ({
    ok: true, status: 200,
    text: async () => JSON.stringify({
      code: 0,
      data: { analysis: { is_media: false, media_type: 'tv', title: 'Sample', season: 0, episode: 0, reason: 'sample video ignored' }, target_path: '' }
    })
  });
  await ctx.analyzePreview();
  assert(elements['pv-badges'].innerHTML.includes('非媒体文件'), 'M8 non-media badge');
  assert(elements['pv-kvs'].innerHTML.includes('sample video ignored'), 'M8 reason displayed');

  resetLogs();
  elements['org-filename'].value = 'Show.Pack.mkv';
  fetchHandler = async () => ({
    ok: true, status: 200,
    text: async () => JSON.stringify({
      code: 0,
      data: { analysis: { is_media: true, media_type: 'tv', title: 'MyShow', season: 0, episode: 0 }, target_path: '/media/tv/MyShow' }
    })
  });
  await ctx.analyzePreview();
  assert(!elements['pv-kvs'].innerHTML.includes('>电影<'), 'M8 tv with season=0 must not display 电影');

  resetLogs();
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/organizer/records')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [{ created_at: '2026-01-01T00:00:00Z', source_type: 'qb', title: 'X', season: 1, episode: 0, status: 'failed', source_path: '/src', target_path: '', quarantine_path: '/quar/x', message: 'disk full' }] }) };
    }
    if (url.startsWith('/api/v1/qb/tasks')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [{ name: 'T1', source: 'manual', progress: 1, state: 'uploading', organized: false, protected: true, organize_error: 'permission denied' }] }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { run_id: 'r1', scanned: 3, organized: 1, skipped: 0, quarantined: 1, unknown: 2, ai_calls: 1, failed: 0 } }) };
  };
  await ctx.loadOrganizeRecords();
  assert(elements['org-records-body'].innerHTML.includes('/quar/x'), 'M9 quarantine_path shown');
  assert(elements['org-records-body'].innerHTML.includes('disk full'), 'M9 message shown');
  assert(!elements['org-records-body'].innerHTML.includes('S01E00'), 'M8 record omits E00');
  await ctx.loadQBTasks();
  assert(elements['qb-tasks-body'].innerHTML.includes('permission denied'), 'M9 organize_error shown');
  await ctx.runOrganize('qb');
  assert(elements['org-run-summary'].innerHTML.includes('未识别 2'), 'M9 unknown count shown');

  // 14. [L] api() does not mutate opts.body; closeModal resets editing IDs
  resetLogs();
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { ok: true } }) });
  const callerOpts = { method: 'POST', body: { hello: 'world' } };
  await ctx.api('/api/v1/test', callerOpts);
  assert.strictEqual(typeof callerOpts.body, 'object', 'L api() must not mutate opts.body');
  state.editingBrushTaskId = 42;
  state.editingSubId = 99;
  ctx.closeModal('brush-modal');
  ctx.closeModal('sub-add-modal');
  assert.strictEqual(state.editingBrushTaskId, null, 'L closeModal resets editingBrushTaskId');
  assert.strictEqual(state.editingSubId, null, 'L closeModal resets editingSubId');

  // 15. Emby AI Library Audit: unrecognized items, missing series, M-Team supplement, untagged education grouping & tag/organize actions
  resetLogs();
  state.activeTab = 'ai';
  state.embySub = 'missing';
  elements['audit-opt-sync'].checked = true;
  elements['audit-opt-mteam'].checked = true;
  elements['edu-dry-run'].checked = true;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/emby/analysis/run' && opts.method === 'POST') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            id: 'audit-ui-1',
            finished_at: '2026-11-22T12:00:00Z',
            summary: {
              total_items: 10, movie_count: 5, series_count: 2, complete_series_count: 1,
              missing_series_count: 1, missing_season_count: 1, missing_episode_count: 3,
              education_item_count: 3, education_group_count: 1, education_untagged_count: 3,
              mteam_checked_count: 1, mteam_available_count: 1, used_ai: true, used_tmdb: true,
              headline: '发现 1 部剧集缺集，3 项无 Tag 教育资源',
              narrative: '《诛仙》缺失 3 集，馒头可一键补充；《新概念英语第一册》已按标题归组。',
              recommendations: ['通过馒头补充《诛仙》', '为无 Tag 教育资源写入 Emby Tag']
            },
            missing_series: [{
              emby_item_id: 'ser-1', title: '诛仙', year: '2022', media_type: 'anime',
              tmdb_id: '206484', library_name: '动漫', existing_episodes: 10, missing_total: 3,
              missing_summary: 'S01 缺 E03, E05-E06', analysis_source: 'tmdb',
              seasons: [{ season: 1, expected_episodes: 13, missing_episodes: [3, 5, 6] }],
              mteam_checked: true, mteam_available: true, mteam_message: '馒头找到 1 个可用种子',
              mteam_candidates: [{ torrent_id: '9001', title: 'Jade.Dynasty.S01.Complete', size: 1073741824, seeders: 30, free: true, match_note: 'S01 全季包' }]
            }],
            education_groups: [{
              group_key: '新概念英语第一册', title: '新概念英语第一册', subject: '语言学习', stage: '通用',
              suggested_tags: ['教育', '语言学习', '新概念英语第一册'],
              suggested_folder: '语言学习/新概念英语第一册',
              item_count: 3, episode_count: 3, missing_tag_count: 3,
              items: [{ emby_item_id: 'edu-1', title: '新概念英语第一册 第01课', item_type: 'Video', existing_tags: [], missing_tags: true, detect_method: 'ai', path: '/edu/01.mp4' }]
            }]
          }
        })
      };
    }
    if (url === '/api/v1/emby/analysis/supplement') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { status: 'downloaded', subscription_id: 12, downloaded: 1, message: '已通过馒头推送 1 个种子' } }) };
    }
    if (url === '/api/v1/emby/analysis/education/tag') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { dry_run: true, total: 3, applied: 3, failed: 0, items: [{ title: '新概念英语第一册 第01课', status: 'dry_run', tags: ['教育', '语言学习'] }] } }) };
    }
    if (url === '/api/v1/emby/analysis/education/organize') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { dry_run: true, education_root: '/media/education', scanned: 3, organized: 3, skipped: 0, failed: 0, items: [{ source_path: '/edu/01.mp4', target_path: '/media/education/语言学习/新概念英语第一册/01.mp4', status: 'dry_run' }] } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.runEmbyAudit();
  assert(elements['audit-headline'].textContent.includes('发现 1 部剧集缺集'), 'Emby audit headline rendered');
  assert(elements['audit-missing-body'].innerHTML.includes('诛仙'), 'Emby audit missing series rendered');
  assert(elements['audit-missing-body'].innerHTML.includes('通过馒头补充'), 'M-Team supplement button rendered');
  assert.strictEqual(state.auditEduDirty, true, 'Education pane deferred while missing subtab active');

  ctx.openMissingCandidatesByIdx(0);
  assert(elements['audit-mt-cands-body'].innerHTML.includes('Jade.Dynasty.S01.Complete'), 'M-Team candidate modal rendered');
  await ctx.downloadAuditCandidateByIdx(0);
  assert(fetchCalls.some(c => c.url === '/api/v1/emby/analysis/supplement'), 'Candidate download calls supplement API');

  // Switching to education subtab renders deferred education groups without extra fetch
  const callsBeforeEduSwitch = fetchCalls.length;
  ctx.switchEmbySub('education');
  assert.strictEqual(fetchCalls.length, callsBeforeEduSwitch, 'switchEmbySub(education) renders deferred report without extra fetch');
  assert.strictEqual(state.auditEduDirty, false, 'Education pane marked clean after lazy render');
  assert(elements['audit-edu-groups'].innerHTML.includes('新概念英语第一册'), 'Education title group rendered');
  assert(elements['audit-edu-groups'].innerHTML.includes('3 项无 Tag'), 'Untagged count badge rendered');

  await ctx.applyEduTagsByIdx(0);
  assert(elements['edu-action-summary'].innerHTML.includes('预计写入 3'), 'Education tag dry-run summary rendered');
  await ctx.organizeEduByIdx(0);
  assert(elements['edu-action-summary'].innerHTML.includes('/media/education'), 'Education organize dry-run summary rendered');
  state.embySub = 'missing';

  // Verify AI timeout/retries/proxy fields round-trip in config form
  state.configObj = { ai: { enabled: true, api_url: 'https://example.invalid/v1', api_key: '***', model: 'demo', timeout_seconds: 60, max_retries: 2, proxy: 'http://127.0.0.1:7890' } };
  ctx.fillConfigForm(state.configObj);
  assert.strictEqual(String(elements['cfg-ai-timeout'].value), '60', 'cfg-ai-timeout filled');
  assert.strictEqual(String(elements['cfg-ai-retries'].value), '2', 'cfg-ai-retries filled');
  assert.strictEqual(elements['cfg-ai-proxy'].value, 'http://127.0.0.1:7890', 'cfg-ai-proxy filled');
  elements['cfg-ai-timeout'].value = '90';
  elements['cfg-ai-retries'].value = '3';
  elements['cfg-ai-proxy'].value = '';
  const collectedCfg = ctx.collectConfigFromForm();
  assert.strictEqual(collectedCfg.ai.timeout_seconds, 90, 'cfg-ai-timeout collected');
  assert.strictEqual(collectedCfg.ai.max_retries, 3, 'cfg-ai-retries collected');
  assert.strictEqual(collectedCfg.ai.proxy, '', 'cfg-ai-proxy collected');

  // 16. Pagination behavior: server-paged endpoints, single-request stats, client-paged audit global index preservation
  resetLogs();
  state.pagers.embyItems.page = 1;
  state.pagers.embyItems.pageSize = 20;
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/emby/items?')) {
      const u = new URL('http://localhost' + url);
      const p = Number(u.searchParams.get('page') || 1);
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{ id: 'e-' + p, name: 'Film Page ' + p, item_type: 'Movie', year: '2025', episodes: [], tags: ['4K'] }],
            total: 45, page: p, page_size: 20, total_pages: 3
          }
        })
      };
    }
    if (url.startsWith('/api/v1/subscriptions?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{ id: 10, title: 'SubPage1', media_type: 'movie', state: 'active', source: 'manual' }],
            total: 25, page: 1, page_size: 20, total_pages: 2,
            stats: { total: 40, active: 25, completed: 12, paused: 3 }
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.loadEmbyItems();
  assert(elements['emby-items-body'].innerHTML.includes('Film Page 1'), 'Emby items page 1 rendered');
  assert(elements['emby-items-pager'].innerHTML.includes('共 <strong>45</strong> 条'), 'Emby pager shows total 45');
  assert(elements['emby-items-pager'].innerHTML.includes("goPagerPage('embyItems',2)"), 'Emby pager page 2 button rendered');
  ctx.goPagerPage('embyItems', 2);
  await new Promise(r => setImmediate(r));
  assert(elements['emby-items-body'].innerHTML.includes('Film Page 2'), 'Emby items navigated to page 2');

  resetLogs();
  elements['sub-state-filter'].value = 'active';
  await ctx.loadSubscriptions();
  assert.strictEqual(fetchCalls.filter(c => c.url.startsWith('/api/v1/subscriptions?')).length, 1, 'Subscriptions paged loads stats in 1 request');
  assert.strictEqual(elements['sub-stat-active'].textContent, 25, 'Subscription active stat populated from paged stats');
  assert(elements['sub-stat-total-meta'].textContent.includes('总订阅 40'), 'Subscription total stat populated from paged stats');

  // Client-side pagination on Emby missing series preserves global idx on page 2
  const manyMissing = Array.from({ length: 25 }, (_, i) => ({
    emby_item_id: 'ms-' + i, title: 'Series #' + i, media_type: 'tv',
    missing_summary: 'S01 缺 E01', existing_episodes: 5, missing_total: 1,
    seasons: [{ season: 1, expected_episodes: 6, missing_episodes: [1] }]
  }));
  state.embyAuditReport = { id: 'rep-big', summary: {}, missing_series: manyMissing, education_groups: [] };
  elements['audit-missing-filter'].value = 'all';
  state.pagers.auditMiss.page = 1;
  state.pagers.auditMiss.pageSize = 10;
  ctx.renderAuditMissing(true);
  assert(elements['audit-missing-body'].innerHTML.includes('Series #0'), 'Audit missing page 1 has #0');
  assert(!elements['audit-missing-body'].innerHTML.includes('Series #10'), 'Audit missing page 1 stops before #10');
  ctx.goPagerPage('auditMiss', 2);
  assert(elements['audit-missing-body'].innerHTML.includes('Series #10'), 'Audit missing page 2 has #10');
  assert(elements['audit-missing-body'].innerHTML.includes("supplementMissingByIdx(10, 'subscribe_only')"), 'Audit missing page 2 uses global idx 10');

  // 17. Performance optimizations: deduplicated audit poll, lazy sub-tabs, reqSeq guard, debounced edu search, summary_only sync
  // 17a. Deduplicated scheduleEmbyAuditPoll + visibilitychange + in-flight poll guard (now on tab-ai)
  resetLogs();
  activeTimers.clear();
  state.activeTab = 'ai';
  state.embyAuditRunning = true;
  document.hidden = false;
  ctx.scheduleEmbyAuditPoll(2000);
  const firstPollTimer = state.embyAuditPollTimer;
  assert(firstPollTimer !== null, 'scheduleEmbyAuditPoll registers timer on ai tab');
  ctx.scheduleEmbyAuditPoll(2000);
  assert.notStrictEqual(state.embyAuditPollTimer, firstPollTimer, 'second scheduleEmbyAuditPoll replaces prior timer');
  assert(!activeTimers.has(firstPollTimer), 'prior poll timer cleared');
  assert.strictEqual(activeTimers.size, 1, 'exactly 1 active poll timer after multiple schedule calls');

  // Hidden document cancels timer, visibilitychange back to visible reschedules
  document.hidden = true;
  (docListeners['visibilitychange'] || []).forEach(fn => fn());
  assert.strictEqual(state.embyAuditPollTimer, null, 'document hidden stops audit poll timer');
  assert.strictEqual(activeTimers.size, 0, 'no active timers while hidden');
  document.hidden = false;
  (docListeners['visibilitychange'] || []).forEach(fn => fn());
  assert(state.embyAuditPollTimer !== null, 'visibilitychange to visible resumes audit poll timer');

  // Switching away from ai tab (even to emby tab) stops audit poll timer
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) });
  ctx.switchTab('emby');
  assert.strictEqual(state.embyAuditPollTimer, null, 'switching from ai to emby stops audit poll timer');

  // Overlapping in-flight pollEmbyAuditStatus guard
  resetLogs();
  state.activeTab = 'ai';
  state.embyAuditRunning = true;
  state.embyAuditPolling = false;
  let resolvePoll;
  fetchHandler = async () => {
    await new Promise(r => { resolvePoll = r; });
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { running: true, phase: 'working' } }) };
  };
  const pollP1 = ctx.pollEmbyAuditStatus();
  const pollP2 = ctx.pollEmbyAuditStatus(); // should return immediately due to embyAuditPolling guard
  resolvePoll();
  await Promise.all([pollP1, pollP2]);
  assert.strictEqual(fetchCalls.filter(c => c.url === '/api/v1/emby/analysis/status').length, 1, 'overlapping pollEmbyAuditStatus only sends 1 fetch');
  ctx.stopEmbyAuditPoll();
  state.embyAuditRunning = false;

  // 17b. Split Emby Library vs AI Organize lazy sub-tab loading & no /healthz spam on tab switch
  resetLogs();
  state.activeTab = 'mteam';
  state.mteamSub = 'search';
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) });
  ctx.refreshCurrentTab();
  await new Promise(r => setImmediate(r));
  assert.strictEqual(fetchCalls.length, 0, 'refreshCurrentTab on mteam/search fires 0 unnecessary requests (no /healthz, no brush tasks/stats)');

  // Pure Emby tab loads Emby status/libraries/items without triggering AI analysis or organize records
  resetLogs();
  state.activeTab = 'emby';
  ctx.loadEmbyTab();
  await new Promise(r => setImmediate(r));
  assert(fetchCalls.some(c => c.url === '/api/v1/emby/status'), 'loadEmbyTab loads /api/v1/emby/status');
  assert(fetchCalls.some(c => c.url === '/api/v1/emby/libraries'), 'loadEmbyTab loads /api/v1/emby/libraries');
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/emby/items')), 'loadEmbyTab loads /api/v1/emby/items');
  assert(!fetchCalls.some(c => c.url === '/api/v1/emby/analysis'), 'loadEmbyTab skips /api/v1/emby/analysis');
  assert(!fetchCalls.some(c => c.url.startsWith('/api/v1/organizer/records')), 'loadEmbyTab skips /api/v1/organizer/records');

  // AI Organize tab skips Emby items & organizer records while on missing subtab, lazy-loads records & subcheck on switch
  resetLogs();
  state.activeTab = 'ai';
  state.embySub = 'missing';
  state.subAuditLoaded = true;
  ctx.loadAITab();
  await new Promise(r => setImmediate(r));
  assert(!fetchCalls.some(c => c.url.startsWith('/api/v1/emby/items')), 'loadAITab on missing subtab skips /api/v1/emby/items');
  assert(!fetchCalls.some(c => c.url.startsWith('/api/v1/organizer/records')), 'loadAITab on missing subtab skips /api/v1/organizer/records');
  resetLogs();
  ctx.switchEmbySub('records');
  await new Promise(r => setImmediate(r));
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/organizer/records')), 'switchEmbySub(records) lazy-loads /api/v1/organizer/records');
  resetLogs();
  state.subAuditLoaded = false;
  ctx.switchEmbySub('subcheck');
  await new Promise(r => setImmediate(r));
  assert(fetchCalls.some(c => c.url === '/api/v1/ai/subscriptions/audit'), 'switchEmbySub(subcheck) lazy-loads /api/v1/ai/subscriptions/audit');

  // 17c. summary_only=true in syncEmby and qbAction('/api/v1/qb/sync')
  resetLogs();
  state.activeTab = 'emby';
  state.embyAuditDirty = false;
  await ctx.syncEmby();
  assert(fetchCalls.some(c => c.url === '/api/v1/emby/sync?summary_only=true'), 'syncEmby uses summary_only=true');
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/emby/items')), 'syncEmby on emby tab reloads /api/v1/emby/items');
  assert.strictEqual(state.embyAuditDirty, true, 'syncEmby marks embyAuditDirty=true');
  resetLogs();
  await ctx.qbAction('/api/v1/qb/sync', '同步完成');
  assert(fetchCalls.some(c => c.url === '/api/v1/qb/sync?summary_only=true'), 'qbAction rewrites /api/v1/qb/sync to summary_only=true');

  // 17d. reqSeq stale out-of-order response protection on paginated loader
  resetLogs();
  let resolveSlowPage1;
  fetchHandler = async (url) => {
    const u = new URL('http://localhost' + url);
    const p = Number(u.searchParams.get('page') || 1);
    if (p === 1) {
      await new Promise(r => { resolveSlowPage1 = r; });
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { items: [{ id: 'stale-1', name: 'STALE PAGE 1', item_type: 'Movie', episodes: [], tags: [] }], total: 40, page: 1, page_size: 20, total_pages: 2 } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { items: [{ id: 'fresh-2', name: 'FRESH PAGE 2', item_type: 'Movie', episodes: [], tags: [] }], total: 40, page: 2, page_size: 20, total_pages: 2 } }) };
  };
  state.pagers.embyItems.page = 1;
  const req1 = ctx.loadEmbyItems(true);
  state.pagers.embyItems.page = 2;
  const req2 = ctx.loadEmbyItems(true);
  await req2;
  assert(elements['emby-items-body'].innerHTML.includes('FRESH PAGE 2'), 'page 2 rendered immediately');
  resolveSlowPage1();
  await req1;
  assert(elements['emby-items-body'].innerHTML.includes('FRESH PAGE 2'), 'reqSeq kept FRESH PAGE 2 after slow page 1 resolved');
  assert(!elements['emby-items-body'].innerHTML.includes('STALE PAGE 1'), 'reqSeq discarded STALE PAGE 1 response');

  // 17e. Debounced edu search + lazy g._hay computation
  activeTimers.clear();
  state.embySub = 'missing';
  const eduReport = {
    id: 'rep-edu-deb',
    summary: { education_group_count: 2 },
    missing_series: [],
    education_groups: [
      { group_key: 'k1', title: '高等数学微积分', subject: '数学', suggested_tags: ['数学'], items: [{ title: '第01讲' }], item_count: 1, missing_tag_count: 1 },
      { group_key: 'k2', title: '英语口语训练', subject: '语言', suggested_tags: ['英语'], items: [{ title: 'Lesson 1' }], item_count: 1, missing_tag_count: 1 }
    ]
  };
  state.embyAuditReport = eduReport;
  ctx.renderEmbyAudit(eduReport);
  assert.strictEqual(eduReport.education_groups[0]._hay, undefined, 'renderEmbyAudit does NOT eagerly build g._hay');
  assert.strictEqual(state.auditEduDirty, true, 'renderEmbyAudit defers hidden education pane');
  elements['edu-search-q'].value = '微积分';
  ctx.debouncedRenderAuditEdu();
  const firstEduTimerCount = activeTimers.size;
  ctx.debouncedRenderAuditEdu(); // cancels previous debounce timer
  assert.strictEqual(firstEduTimerCount, 1, 'debounce schedules 1 timer');
  assert.strictEqual(activeTimers.size, 1, 'second keystroke replaces debounce timer');
  // Execute the single pending debounce callback
  const pendingTimers = Array.from(activeTimers.values());
  activeTimers.clear();
  pendingTimers.forEach(t => t.fn());
  assert(typeof eduReport.education_groups[0]._hay === 'string' && eduReport.education_groups[0]._hay.includes('微积分'), 'g._hay computed lazily on first education filter');
  assert(elements['audit-edu-groups'].innerHTML.includes('高等数学微积分'), 'debounced edu search rendered matching group');
  assert(!elements['audit-edu-groups'].innerHTML.includes('英语口语训练'), 'debounced edu search filtered out non-matching group');
  elements['edu-search-q'].value = '';

  // 18. Round 2 UI Performance: dashboardDirty 10s cache + reqSeq, lazy subscribe panes, lazy concurrent EmbyAudit, in-place toggles
  // 18a. dashboardDirty + dashboardLoadedAt 10s skip & nextReqSeq('dashboard') stale-response guard
  resetLogs();
  state.activeTab = 'dashboard';
  state.dashboardDirty = true;
  state.dashboardLoadedAt = 0;
  fetchHandler = async (url) => {
    if (url === '/api/v1/dashboard') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { uptime_sec: 300, modules: { brush: true }, brush: { active_tasks: 1, task_count: 1 }, qb: { connected: true, synced_tasks: 5 }, organizer: { qb_auto_organize: true } } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.loadDashboard();
  assert.strictEqual(state.dashboardDirty, false, 'loadDashboard clears dashboardDirty');
  assert(state.dashboardLoadedAt > 0, 'loadDashboard records dashboardLoadedAt');

  resetLogs();
  ctx.switchTab('mteam');
  resetLogs();
  ctx.switchTab('dashboard');
  await new Promise(r => setImmediate(r));
  assert.strictEqual(fetchCalls.filter(c => c.url === '/api/v1/dashboard').length, 0, 'switchTab(dashboard) within 10s skips /api/v1/dashboard when clean');

  state.dashboardDirty = true;
  resetLogs();
  ctx.switchTab('dashboard');
  await new Promise(r => setImmediate(r));
  assert.strictEqual(fetchCalls.filter(c => c.url === '/api/v1/dashboard').length, 1, 'switchTab(dashboard) reloads when dashboardDirty=true');

  // Stale dashboard response discarded by nextReqSeq('dashboard')
  resetLogs();
  let resolveSlowDash;
  let dashCallNo = 0;
  fetchHandler = async (url) => {
    if (url === '/api/v1/dashboard') {
      dashCallNo++;
      if (dashCallNo === 1) {
        await new Promise(r => { resolveSlowDash = r; });
        return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { uptime_sec: 10, qb: { connected: true, synced_tasks: 111 } } }) };
      }
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { uptime_sec: 20, qb: { connected: true, synced_tasks: 222 } } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  const dashP1 = ctx.loadDashboard();
  const dashP2 = ctx.loadDashboard();
  await dashP2;
  assert.strictEqual(String(elements['nav-qb-cnt'].textContent), '222', 'fresh dashboard rendered');
  resolveSlowDash();
  await dashP1;
  assert.strictEqual(String(elements['nav-qb-cnt'].textContent), '222', 'stale dashboard response ignored by reqSeq');

  // 18b. Lazy loadSubscribeTab + subLoaded/subDirty + gated mutation refresh
  resetLogs();
  state.activeTab = 'subscribe';
  state.subPane = 'list';
  state.subLoaded = { list: false, unavailable: false, history: false };
  state.subDirty = { list: false, unavailable: false, history: false };
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/subscriptions/unavailable')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { items: [], no_resource_count: 0 } }) };
    }
    if (url.startsWith('/api/v1/subscriptions/history')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { items: [], total: 0, page: 1, page_size: 20, total_pages: 0, stats: {} } }) };
    }
    if (url.startsWith('/api/v1/subscriptions?')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { items: [], total: 0, page: 1, page_size: 20, total_pages: 0, stats: { total: 0, active: 0, completed: 0 } } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { deleted: 5 } }) };
  };
  await ctx.loadSubscribeTab();
  assert.strictEqual(fetchCalls.length, 1, 'lazy loadSubscribeTab only fetches active subPane (list)');
  assert(fetchCalls[0].url.startsWith('/api/v1/subscriptions?'), 'fetched only list pane');
  assert.strictEqual(state.subLoaded.list, true, 'subLoaded.list marked true');
  assert.strictEqual(state.subLoaded.unavailable, false, 'subLoaded.unavailable remains false');
  assert.strictEqual(state.subLoaded.history, false, 'subLoaded.history remains false');

  // Switching to unavailable loads it once; switching back to clean list does 0 fetches
  resetLogs();
  ctx.switchSubPane('unavailable');
  await new Promise(r => setImmediate(r));
  assert.strictEqual(fetchCalls.filter(c => c.url === '/api/v1/subscriptions/unavailable').length, 1, 'switchSubPane(unavailable) lazy-loads unavailable');
  resetLogs();
  ctx.switchSubPane('list');
  await new Promise(r => setImmediate(r));
  assert.strictEqual(fetchCalls.length, 0, 'switchSubPane(list) skips fetch when loaded & clean');

  // Mutation on list refreshes list immediately and marks unavailable dirty WITHOUT fetching unavailable while hidden
  resetLogs();
  confirmResponses.push(true);
  await ctx.deleteSub(5);
  await new Promise(r => setImmediate(r));
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/subscriptions?')), 'deleteSub refreshes active list pane');
  assert(!fetchCalls.some(c => c.url.startsWith('/api/v1/subscriptions/unavailable')), 'deleteSub does NOT fetch hidden unavailable pane');
  assert.strictEqual(state.subDirty.unavailable, true, 'deleteSub marks hidden unavailable pane dirty');
  resetLogs();
  ctx.switchSubPane('unavailable');
  await new Promise(r => setImmediate(r));
  assert.strictEqual(fetchCalls.filter(c => c.url === '/api/v1/subscriptions/unavailable').length, 1, 'switchSubPane(unavailable) reloads when dirty');

  // 18c. EmbyAudit overview KPI hydration on AI records when unloaded/dirty + concurrent Promise.all + gated hidden-pane mutation refreshes
  resetLogs();
  state.activeTab = 'ai';
  state.embySub = 'records';
  state.embyAuditLoaded = false;
  state.embyAuditDirty = false;
  state.subAuditLoaded = true;
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) });
  ctx.loadAITab();
  await new Promise(r => setImmediate(r));
  assert(fetchCalls.some(c => c.url === '/api/v1/emby/analysis'), 'loadAITab on records hydrates Overview KPIs when !embyAuditLoaded');
  assert(fetchCalls.some(c => c.url === '/api/v1/emby/analysis/status'), 'loadAITab on records fetches analysis status when !embyAuditLoaded');
  assert.strictEqual(state.embyAuditLoaded, true, 'loadAITab marks embyAuditLoaded=true after loading');

  // When already loaded and clean on records, loadAITab skips duplicate /emby/analysis
  resetLogs();
  state.embyAuditLoaded = true;
  state.embyAuditDirty = false;
  ctx.loadAITab();
  await new Promise(r => setImmediate(r));
  assert(!fetchCalls.some(c => c.url === '/api/v1/emby/analysis'), 'loadAITab on records skips /api/v1/emby/analysis when already loaded and clean');

  // Verify loadEmbyAudit issues analysis and status CONCURRENTLY via Promise.all
  resetLogs();
  state.embyAuditLoaded = false;
  state.embyAuditDirty = true;
  let resolveRep, resolveSt;
  const startedUrls = [];
  fetchHandler = async (url) => {
    startedUrls.push(url);
    if (url === '/api/v1/emby/analysis') {
      await new Promise(r => { resolveRep = r; });
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: eduReport }) };
    }
    if (url === '/api/v1/emby/analysis/status') {
      await new Promise(r => { resolveSt = r; });
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { running: false } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  ctx.switchEmbySub('missing');
  assert(startedUrls.includes('/api/v1/emby/analysis') && startedUrls.includes('/api/v1/emby/analysis/status'),
    'loadEmbyAudit launches /analysis and /analysis/status concurrently via Promise.all');
  resolveRep();
  resolveSt();
  await new Promise(r => setImmediate(r));
  assert.strictEqual(state.embyAuditLoaded, true, 'embyAuditLoaded set after concurrent load');

  // Gated hidden-pane refreshes: applyEduTags (!dry_run) on AI education pane must NOT fetch /emby/items
  resetLogs();
  state.activeTab = 'ai';
  state.embySub = 'education';
  fetchHandler = async (url) => {
    if (url === '/api/v1/emby/analysis/education/tag') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { dry_run: false, total: 1, applied: 1, failed: 0, items: [] } }) };
    }
    if (url === '/api/v1/emby/analysis/education/organize') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { dry_run: false, scanned: 1, organized: 1, skipped: 0, failed: 0, items: [] } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.runApplyEduTags(['k1'], false, false, '数学');
  assert(!fetchCalls.some(c => c.url.startsWith('/api/v1/emby/items')), 'runApplyEduTags does NOT fetch hidden /api/v1/emby/items');
  resetLogs();
  await ctx.runOrganizeEdu(['k1'], false, '数学');
  assert(!fetchCalls.some(c => c.url.startsWith('/api/v1/organizer/records')), 'runOrganizeEdu does NOT fetch hidden /api/v1/organizer/records');

  // 18d. In-place toggleAllMissingChecks & in-place toggleEduGroupExpand (no full innerHTML rebuild)
  state.embySub = 'missing';
  state.embyAuditReport = {
    id: 'rep-inplace',
    summary: { missing_series_count: 2, education_group_count: 2 },
    missing_series: [
      { emby_item_id: 'm1', title: 'Show 1', media_type: 'tv', missing_summary: 'S01E01', seasons: [{ season: 1, missing_episodes: [1] }] },
      { emby_item_id: 'm2', title: 'Show 2', media_type: 'tv', missing_summary: 'S01E02', seasons: [{ season: 1, missing_episodes: [2] }] }
    ],
    education_groups: [
      { group_key: 'eg1', title: '物理课程', subject: '物理', suggested_tags: ['物理'], item_count: 1, missing_tag_count: 1, items: [{ title: '第1课', item_type: 'Video', existing_tags: [], path: '/edu/1.mp4' }] },
      { group_key: 'eg2', title: '化学课程', subject: '化学', suggested_tags: ['化学'], item_count: 1, missing_tag_count: 1, items: [{ title: '第1课', item_type: 'Video', existing_tags: [], path: '/edu/2.mp4' }] }
    ]
  };
  state.auditSelectedMissing = {};
  state.auditExpandedEdu = {};
  ctx.renderAuditMissing(true);
  const missBodyBefore = elements['audit-missing-body'].innerHTML;
  assert(missBodyBefore.includes('audit-miss-chk'), 'renderAuditMissing attaches .audit-miss-chk class');
  const mockChks = [{ checked: false }, { checked: false }];
  elements['audit-missing-body'].querySelectorAll = (sel) => sel === '.audit-miss-chk' ? mockChks : [];
  let missBodyRebuilt = false;
  let missBodyVal = missBodyBefore;
  Object.defineProperty(elements['audit-missing-body'], 'innerHTML', {
    configurable: true,
    get: () => missBodyVal,
    set: (v) => { missBodyRebuilt = true; missBodyVal = v; }
  });
  ctx.toggleAllMissingChecks(true);
  assert.strictEqual(missBodyRebuilt, false, 'toggleAllMissingChecks must NOT rebuild audit-missing-body.innerHTML');
  assert.strictEqual(mockChks[0].checked, true, 'checkbox 0 patched checked=true in-place');
  assert.strictEqual(mockChks[1].checked, true, 'checkbox 1 patched checked=true in-place');
  assert.strictEqual(elements['audit-missing-sel-cnt'].textContent, '已选 2 项', 'selection counter updated in-place');
  ctx.toggleAllMissingChecks(false);
  assert.strictEqual(missBodyRebuilt, false, 'unchecking all also does NOT rebuild innerHTML');
  assert.strictEqual(mockChks[0].checked, false, 'checkbox 0 patched checked=false in-place');
  assert.strictEqual(elements['audit-missing-sel-cnt'].textContent, '', 'selection counter cleared in-place');
  delete elements['audit-missing-body'].innerHTML;
  elements['audit-missing-body'].innerHTML = missBodyVal;

  // In-place toggleEduGroupExpand
  state.embySub = 'education';
  ctx.renderAuditEducation(true);
  const eduHtmlBefore = elements['audit-edu-groups'].innerHTML;
  assert(eduHtmlBefore.includes('data-edu-items="0"') && eduHtmlBefore.includes('data-edu-toggle="0"'), 'edu card renders in-place expand slot & button markers');
  const mockSlot0 = { innerHTML: '' };
  const mockBtn0 = { textContent: '展开明细 (1)' };
  elements['audit-edu-groups'].querySelector = (sel) => {
    if (sel === '[data-edu-items="0"]') return mockSlot0;
    if (sel === '[data-edu-toggle="0"]') return mockBtn0;
    return null;
  };
  let eduRebuilt = false;
  let eduVal = eduHtmlBefore;
  Object.defineProperty(elements['audit-edu-groups'], 'innerHTML', {
    configurable: true,
    get: () => eduVal,
    set: (v) => { eduRebuilt = true; eduVal = v; }
  });
  ctx.toggleEduGroupExpand(0);
  assert.strictEqual(eduRebuilt, false, 'toggleEduGroupExpand must NOT rebuild audit-edu-groups.innerHTML');
  assert(mockSlot0.innerHTML.includes('第1课'), 'expand slot populated in-place');
  assert.strictEqual(mockBtn0.textContent, '收起明细', 'expand button label updated to 收起明细 in-place');
  ctx.toggleEduGroupExpand(0);
  assert.strictEqual(eduRebuilt, false, 'collapsing also does NOT rebuild audit-edu-groups.innerHTML');
  assert.strictEqual(mockSlot0.innerHTML, '', 'expand slot cleared in-place');
  assert.strictEqual(mockBtn0.textContent, '展开明细 (1)', 'expand button label restored in-place');
  delete elements['audit-edu-groups'].innerHTML;
  elements['audit-edu-groups'].innerHTML = eduVal;

  // 19. Round 3 UI Performance & Correctness fixes
  // 19a. All 4 always-visible Subscribe KPI cards hydrated immediately from GET /api/v1/subscriptions stats in 1 request,
  //      and loadSubscribeTab() handles subPane === 'douban' cleanly.
  resetLogs();
  state.activeTab = 'subscribe';
  state.subPane = 'list';
  state.subLoaded = { list: false, unavailable: false, history: false };
  state.subDirty = { list: false, unavailable: false, history: false };
  elements['sub-state-filter'].value = '';
  elements['sub-filter-q'].value = '';
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/subscriptions?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{ id: 1, title: '三体', media_type: 'tv', state: 'active', source: 'douban' }],
            total: 1, page: 1, page_size: 20, total_pages: 1,
            stats: {
              total: 15, active: 9, completed: 5, paused: 1,
              unavailable_total: 4, no_resource: 2, error_count: 1, unsearched: 1,
              history_downloading: 3, history_completed: 2, history_organized: 8
            }
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.loadSubscribeTab();
  assert.strictEqual(fetchCalls.length, 1, 'R3-A#3 hydrates all 4 Subscribe KPI cards in 1 request');
  assert.strictEqual(String(elements['sub-stat-active'].textContent), '9', 'R3-A#3 active KPI');
  assert.strictEqual(elements['sub-stat-total-meta'].textContent, '总订阅 15 · 已完成 5', 'R3-A#3 total meta');
  assert.strictEqual(String(elements['sub-stat-unavail'].textContent), '4', 'R3-A#3 unavailable KPI hydrated from list stats');
  assert.strictEqual(elements['sub-stat-unavail-meta'].textContent, '确认无源 2 · 异常 1 · 待搜 1', 'R3-A#3 unavailable meta hydrated');
  assert.strictEqual(String(elements['sub-stat-downloading'].textContent), '3', 'R3-A#3 downloading KPI hydrated');
  assert.strictEqual(String(elements['sub-stat-done'].textContent), '10', 'R3-A#3 done KPI (organized+completed) hydrated');
  assert.strictEqual(elements['sub-stat-done-meta'].textContent, '已入库 8 · 待整理 2', 'R3-A#3 done meta hydrated');

  // subPane === 'douban' skips reload when clean, and refreshes KPIs when dirty
  resetLogs();
  state.subPane = 'douban';
  await ctx.loadSubscribeTab();
  assert.strictEqual(fetchCalls.length, 0, 'loadSubscribeTab on clean douban pane fires 0 requests');
  state.subDirty.list = true;
  await ctx.loadSubscribeTab();
  assert.strictEqual(fetchCalls.length, 1, 'loadSubscribeTab on dirty douban pane refreshes KPIs via 1 subscriptions request');
  assert(fetchCalls[0].url.startsWith('/api/v1/subscriptions?'), 'dirty douban pane refreshes subscriptions KPIs');
  assert.strictEqual(state.subDirty.list, false, 'dirty flag cleared after douban KPI refresh');

  // 19b. Emby audit modal targets series by stable emby_item_id even after renderAuditMissing() removes/shifts items in auditMissingFiltered
  resetLogs();
  state.activeTab = 'ai';
  state.embySub = 'missing';
  state.embyAuditReport = {
    id: 'rep-modal-id',
    summary: { missing_series_count: 2 },
    missing_series: [
      {
        emby_item_id: 'ser-A', title: '剧集A', year: '2024', media_type: 'tv',
        missing_summary: 'S01 缺 E02', existing_episodes: 1, missing_total: 1,
        seasons: [{ season: 1, expected_episodes: 2, missing_episodes: [2] }],
        mteam_checked: true, mteam_available: true, mteam_message: '2 个候选',
        mteam_candidates: [
          { torrent_id: 't-A1', title: 'Series.A.S01E02', size: 1000, seeders: 10, free: true },
          { torrent_id: 't-A2', title: 'Series.A.S01.Complete', size: 2000, seeders: 20, free: true }
        ]
      },
      {
        emby_item_id: 'ser-B', title: '剧集B', year: '2025', media_type: 'tv',
        missing_summary: 'S01 缺 E01', existing_episodes: 0, missing_total: 1,
        seasons: [{ season: 1, expected_episodes: 1, missing_episodes: [1] }],
        mteam_checked: true, mteam_available: true, mteam_message: '1 个候选',
        mteam_candidates: [{ torrent_id: 't-B1', title: 'Series.B.S01E01', size: 500, seeders: 5, free: false }]
      }
    ],
    education_groups: []
  };
  elements['audit-missing-filter'].value = 'unsub';
  ctx.renderAuditMissing(true);
  assert.strictEqual(state.auditMissingFiltered.length, 2, 'both ser-A and ser-B visible under unsub filter');
  ctx.openMissingCandidatesByIdx(0);
  assert.strictEqual(state.auditModalSeriesId, 'ser-A', 'modal tracks stable emby_item_id=ser-A');

  const modalPayloads = [];
  fetchHandler = async (url, opts) => {
    modalPayloads.push({ url, body: opts && opts.body ? JSON.parse(opts.body) : null });
    if (url === '/api/v1/emby/analysis/mteam-check') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { available: false, candidates: [], message: '暂无匹配' } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { status: 'downloaded', message: 'ok' } }) };
  };
  // Download candidate 0 for ser-A -> sets supplement_status='downloaded' and re-renders auditMissingFiltered under 'unsub' filter,
  // which REMOVES ser-A and shifts ser-B into auditMissingFiltered[0]!
  await ctx.downloadAuditCandidateByIdx(0);
  assert.strictEqual(state.auditMissingFiltered.length, 1, 'ser-A removed from unsub filtered list');
  assert.strictEqual(state.auditMissingFiltered[0].emby_item_id, 'ser-B', 'ser-B shifted to positional index 0');

  // Subsequent modal actions MUST STILL target ser-A (NOT ser-B)!
  await ctx.recheckModalMissingMTeam();
  assert.strictEqual(modalPayloads[modalPayloads.length - 1].body.emby_item_id, 'ser-A', 'recheckModalMissingMTeam still targets ser-A after filter shift');
  state.auditModalCandidates = [{ torrent_id: 't-A2', title: 'Series.A.S01.Complete', size: 2000 }];
  await ctx.downloadAuditCandidateByIdx(0);
  assert.strictEqual(modalPayloads[modalPayloads.length - 1].body.emby_item_id, 'ser-A', 'second downloadAuditCandidateByIdx still targets ser-A');
  await ctx.supplementModalSeries('subscribe_only');
  assert.strictEqual(modalPayloads[modalPayloads.length - 1].body.emby_item_id, 'ser-A', 'supplementModalSeries still targets ser-A even after ser-B occupies index 0');
  elements['audit-missing-filter'].value = 'all';

  // 19c. Returning to tab-ai on records while embyAuditRunning resumes polling, completion cleans state,
  //      poll error retries 3 times before clearing busy, and loadEmbyAudit error does NOT set embyAuditLoaded=true.
  resetLogs();
  activeTimers.clear();
  state.activeTab = 'ai';
  state.embySub = 'records';
  state.embyAuditRunning = true;
  state.embyAuditPollTimer = null;
  state.embyAuditPolling = false;
  state.embyAuditPollErrors = 0;
  document.hidden = false;
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) });
  ctx.loadAITab();
  await new Promise(r => setImmediate(r));
  assert(state.embyAuditPollTimer !== null, 'R3-A#2 loadAITab on records resumes audit polling when embyAuditRunning=true');
  const firstResumeTimer = activeTimers.get(state.embyAuditPollTimer);
  assert.strictEqual(firstResumeTimer.delay, 500, 'R3-A#2 resumes poll with 500ms delay');

  // Transient poll errors retry up to 3 times before clearing embyAuditRunning + warning toast
  resetLogs();
  activeTimers.clear();
  state.embyAuditPollTimer = null;
  state.embyAuditPolling = false;
  state.embyAuditRunning = true;
  state.embyAuditPollErrors = 0;
  fetchHandler = async () => ({ ok: false, status: 502, text: async () => JSON.stringify({ code: 502, message: 'bad gateway' }) });
  for (let attempt = 1; attempt <= 3; attempt++) {
    await ctx.pollEmbyAuditStatus();
    assert.strictEqual(state.embyAuditRunning, true, 'R3-A#2 keeps embyAuditRunning=true on transient poll error #' + attempt);
    assert.strictEqual(state.embyAuditPollErrors, attempt, 'R3-A#2 increments embyAuditPollErrors to ' + attempt);
    assert(state.embyAuditPollTimer !== null, 'R3-A#2 schedules retry timer on error #' + attempt);
    activeTimers.clear();
    state.embyAuditPollTimer = null;
  }
  await ctx.pollEmbyAuditStatus();
  assert.strictEqual(state.embyAuditRunning, false, 'R3-A#2 clears embyAuditRunning after exceeding 3 consecutive retries');
  assert.strictEqual(state.embyAuditPollErrors, 0, 'R3-A#2 resets embyAuditPollErrors after giving up');
  assert(toasts.some(x => x.cls.includes('warn')), 'R3-A#2 shows warning toast after poll retries exhausted');

  // Async poll completion resets audit selections/expansions and marks dashboard dirty
  resetLogs();
  activeTimers.clear();
  state.activeTab = 'ai';
  state.embySub = 'records';
  state.embyAuditRunning = true;
  state.embyAuditPolling = false;
  state.dashboardDirty = false;
  state.auditSelectedUnrec = { 'u1': true };
  state.auditSelectedMissing = { 'm1': true };
  state.auditSelectedEdu = { 'k1': true };
  state.auditExpandedEdu = { 'k1': true };
  fetchHandler = async (url) => {
    if (url === '/api/v1/emby/analysis/status') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { running: false } }) };
    }
    if (url === '/api/v1/emby/analysis') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: eduReport }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.pollEmbyAuditStatus();
  assert.strictEqual(state.embyAuditRunning, false, 'R3-A#2 completion clears embyAuditRunning');
  assert.strictEqual(Object.keys(state.auditSelectedUnrec).length, 0, 'R3-A#2 completion clears auditSelectedUnrec');
  assert.strictEqual(Object.keys(state.auditSelectedMissing).length, 0, 'R3-A#2 completion clears auditSelectedMissing');
  assert.strictEqual(Object.keys(state.auditSelectedEdu).length, 0, 'R3-A#2 completion clears auditSelectedEdu');
  assert.strictEqual(Object.keys(state.auditExpandedEdu).length, 0, 'R3-A#2 completion clears auditExpandedEdu');
  assert.strictEqual(state.dashboardDirty, true, 'R3-A#2 completion marks dashboardDirty');
  assert(fetchCalls.some(c => c.url === '/api/v1/emby/analysis'), 'R3-A#2 completion reloads /api/v1/emby/analysis');

  // Failed /api/v1/emby/analysis fetch in loadEmbyAudit must NOT mark embyAuditLoaded=true or clear embyAuditDirty
  resetLogs();
  state.embyAuditLoaded = false;
  state.embyAuditDirty = true;
  fetchHandler = async (url) => {
    if (url === '/api/v1/emby/analysis') {
      return { ok: false, status: 500, text: async () => JSON.stringify({ code: 500, message: 'sqlite busy' }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { running: false } }) };
  };
  await ctx.loadEmbyAudit();
  assert.strictEqual(state.embyAuditLoaded, false, 'R3-A#2 failed loadEmbyAudit must NOT cache embyAuditLoaded=true');
  assert.strictEqual(state.embyAuditDirty, true, 'R3-A#2 failed loadEmbyAudit keeps embyAuditDirty=true');

  // 19d. Shared reqSeq('mteam') guards searchMTeam() vs loadLargePacks() out-of-order responses and resets mt-page
  resetLogs();
  elements['mt-keyword'].value = 'SlowSearch';
  elements['mt-page'].value = '3';
  let resolveSlowSearch;
  fetchHandler = async (url) => {
    if (url === '/api/v1/mteam/search') {
      await new Promise(r => { resolveSlowSearch = r; });
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: { items: [{ id: 's-stale', title: 'STALE SEARCH RESULT', size: 1024, seeders: 1, leechers: 0 }], total: 1, page: 3, page_size: 20 }
        })
      };
    }
    if (url.startsWith('/api/v1/mteam/large-packs')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: { items: [{ id: 'lp-fresh', title: 'FRESH LARGE PACK', size: 107374182400, seeders: 50, leechers: 2, free: true }], count: 1, min_gb: 50 }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  const searchP = ctx.searchMTeam();
  const largeP = ctx.loadLargePacks();
  await largeP;
  assert.strictEqual(state.mteamMode, 'large_packs', 'R3-A#9 loadLargePacks won and set mteamMode=large_packs');
  assert.strictEqual(elements['mt-page'].value, '1', 'R3-A#9 loadLargePacks reset mt-page to 1');
  assert(elements['mt-results'].innerHTML.includes('FRESH LARGE PACK'), 'R3-A#9 large pack rendered');
  resolveSlowSearch();
  await searchP;
  assert.strictEqual(state.mteamMode, 'large_packs', 'R3-A#9 stale searchMTeam did NOT clobber mteamMode');
  assert.strictEqual(elements['mt-page'].value, '1', 'R3-A#9 stale searchMTeam did NOT clobber mt-page');
  assert(elements['mt-results'].innerHTML.includes('FRESH LARGE PACK'), 'R3-A#9 stale searchMTeam did NOT clobber table DOM');
  assert(!elements['mt-results'].innerHTML.includes('STALE SEARCH RESULT'), 'R3-A#9 stale search result discarded');

  // Reverse race: slow loadLargePacks resolving after newer searchMTeam is discarded
  resetLogs();
  let resolveSlowLP;
  elements['mt-page'].value = '2';
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/mteam/large-packs')) {
      await new Promise(r => { resolveSlowLP = r; });
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({ code: 0, data: { items: [{ id: 'lp-stale', title: 'STALE LARGE PACK', size: 5000, seeders: 2, leechers: 0 }], count: 1 } })
      };
    }
    return {
      ok: true, status: 200,
      text: async () => JSON.stringify({ code: 0, data: { items: [{ id: 's-fresh', title: 'FRESH SEARCH HIT', size: 2048, seeders: 9, leechers: 1 }], total: 1, page: 2, page_size: 20 } })
    };
  };
  const slowLargeP = ctx.loadLargePacks();
  const fastSearchP = ctx.searchMTeam();
  await fastSearchP;
  assert.strictEqual(state.mteamMode, 'search', 'R3-A#9 newer searchMTeam set mteamMode=search');
  assert(elements['mt-results'].innerHTML.includes('FRESH SEARCH HIT'), 'R3-A#9 newer search result rendered');
  resolveSlowLP();
  await slowLargeP;
  assert.strictEqual(state.mteamMode, 'search', 'R3-A#9 stale loadLargePacks did NOT clobber mteamMode');
  assert.strictEqual(elements['mt-page'].value, '2', 'R3-A#9 stale loadLargePacks did NOT clobber mt-page');
  assert(elements['mt-results'].innerHTML.includes('FRESH SEARCH HIT'), 'R3-A#9 stale loadLargePacks did NOT clobber search results');
  assert(!elements['mt-results'].innerHTML.includes('STALE LARGE PACK'), 'R3-A#9 stale large pack discarded');

  // 20. Completed subscriptions are excluded from 我的订阅 and shown in 订阅完成记录
  resetLogs();
  state.activeTab = 'subscribe';
  state.subPane = 'list';
  state.subLoaded = { list: false, unavailable: false, history: false };
  state.subDirty = { list: false, unavailable: false, history: false };
  elements['sub-state-filter'].value = '';
  elements['sub-filter-q'].value = '';
  elements['sub-completed-q'].value = '';
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/subscriptions?')) {
      const u = new URL('http://localhost' + url);
      const st = u.searchParams.get('state');
      if (st === 'completed') {
        return {
          ok: true, status: 200,
          text: async () => JSON.stringify({
            code: 0,
            data: {
              items: [{
                id: 88, title: '牧神记', year: '2024', media_type: 'anime',
                season: 1, total_episodes: 109, state: 'completed', source: 'emby_audit',
                last_search_status: 'completed', last_search_message: '已推送下载 18 个种子（订阅已完成）',
                completed_at: '2026-11-23T02:01:15+08:00'
              }],
              total: 1, page: 1, page_size: 10, total_pages: 1,
              stats: { total: 8, active: 7, completed: 1, paused: 0 }
            }
          })
        };
      }
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{ id: 12, title: '凡人修仙传', year: '2020', media_type: 'anime', season: 1, total_episodes: 200, missing_episodes: [1, 2], state: 'active', source: 'emby_audit' }],
            total: 1, page: 1, page_size: 20, total_pages: 1,
            stats: { total: 8, active: 7, completed: 1, paused: 0 }
          }
        })
      };
    }
    if (url.startsWith('/api/v1/subscriptions/history?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{ id: 501, subscription_id: 88, title: '牧神记', year: '2024', media_type: 'anime', episodes: 'S01E01', torrent_title: 'MuShenJi.E01', status: 'organized', source: 'subscribe' }],
            total: 1, page: 1, page_size: 20, total_pages: 1,
            stats: { total: 1, downloading: 0, completed: 0, organized: 1 }
          }
        })
      };
    }
    if (url === '/api/v1/subscriptions/88' && opts && opts.method === 'PUT') {
      const sent = JSON.parse(opts.body);
      assert.strictEqual(sent.state, 'active', 'resubscribeCompletedSub sends state=active');
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { id: 88, title: '牧神记', state: 'active' } }) };
    }
    if (url === '/api/v1/subscriptions/12' && opts && opts.method === 'PUT') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { id: 12, title: '凡人修仙传', state: 'completed' } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };

  // 我的订阅 defaults to state=unfinished (never lists completed) and hydrates completed tab badge
  await ctx.loadSubscriptions();
  assert(fetchCalls.some(c => c.url.includes('state=unfinished')), 'loadSubscriptions defaults to state=unfinished');
  assert.strictEqual(elements['sub-completed-cnt'].textContent, '(1)', 'completed card badge hydrated');
  assert.strictEqual(elements['sub-completed-tab-cnt'].textContent, '(1)', 'completed tab badge hydrated');

  // Switching to history pane loads BOTH state=completed subscriptions and download history
  resetLogs();
  ctx.switchSubPane('history');
  await new Promise(r => setImmediate(r));
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/subscriptions?') && c.url.includes('state=completed')), 'history pane fetches completed subscriptions');
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/subscriptions/history?')), 'history pane fetches download history');
  assert(elements['sub-completed-body'].innerHTML.includes('牧神记'), 'completed subscription rendered in #sub-completed-body');
  assert(elements['sub-completed-body'].innerHTML.includes('resubscribeCompletedSub(88)'), 'completed subscription renders resubscribe action');
  assert(elements['sub-hist-body'].innerHTML.includes('MuShenJi.E01'), 'download history rendered in #sub-hist-body');
  assert.strictEqual(state.subLoaded.history, true, 'subLoaded.history set after both completed & history loads succeed');

  // openSubModal resolves completed subscriptions from state.completedSubscriptions
  ctx.openSubModal(88);
  assert.strictEqual(elements['sub-title'].value, '牧神记', 'openSubModal populates completed subscription title');
  assert.strictEqual(elements['sub-state'].value, 'completed', 'openSubModal populates completed state');

  // resubscribeCompletedSub reactivates via PUT and marks list dirty
  resetLogs();
  await ctx.resubscribeCompletedSub(88);
  await new Promise(r => setImmediate(r));
  assert(fetchCalls.some(c => c.url === '/api/v1/subscriptions/88' && c.opts && c.opts.method === 'PUT'), 'resubscribeCompletedSub PUTs subscription');
  assert.strictEqual(state.subDirty.list, true, 'resubscribeCompletedSub marks list pane dirty');

  // Marking an active subscription completed from 我的订阅 marks history dirty
  resetLogs();
  state.subPane = 'list';
  state.subDirty.history = false;
  ctx.openSubModal(12);
  elements['sub-state'].value = 'completed';
  await ctx.saveSubscription();
  await new Promise(r => setImmediate(r));
  assert.strictEqual(state.subDirty.history, true, 'saveSubscription marks history pane dirty when hidden');

  // 21. Emby Library vs AI Organize split: library card click filter, unscraped badge,
  //     AI unrecognized item recognition & organize, and AI Douban subscription accuracy audit + one-click fix.
  resetLogs();
  state.activeTab = 'emby';
  fetchHandler = async (url) => {
    if (url === '/api/v1/emby/libraries') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: [
            { id: 'lib-1', name: '电影', collection_type: 'movies', paths: ['/mnt/华语电影'] },
            { id: 'lib-2', name: '未识别', collection_type: 'mixed', paths: ['/mnt/未识别'] }
          ]
        })
      };
    }
    if (url.startsWith('/api/v1/emby/items?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [
              { id: 'u-emby-1', name: 'Doctor-X FINAL', item_type: 'Movie', year: '', tmdb_id: '', imdb_id: '', library_name: '未识别', path: '/mnt/未识别/Doctor-X.mkv', episodes: [], tags: [] }
            ],
            total: 1, page: 1, page_size: 20, total_pages: 1
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.loadEmbyLibraries();
  assert(elements['emby-libs-grid'].innerHTML.includes('去 AI 归位'), '未识别 library card displays clickable 去 AI 归位 button');
  assert(elements['emby-libs-grid'].innerHTML.includes('openAIUnrecFromLibCard(event)'), '未识别 AI button invokes openAIUnrecFromLibCard');
  assert(elements['emby-libs-grid'].innerHTML.includes('filterEmbyByLibrary(1)'), 'library card renders clickable filter handler');
  let scrolledToItems = false;
  elements['emby-items-card'].scrollIntoView = () => { scrolledToItems = true; };
  ctx.filterEmbyByLibrary(1);
  await new Promise(r => setImmediate(r));
  assert.strictEqual(state.embyActiveLibrary, '未识别', 'filterEmbyByLibrary records active library');
  assert.strictEqual(elements['emby-item-q'].value, '未识别', 'filterEmbyByLibrary fills #emby-item-q with library name');
  assert(elements['emby-active-lib-pill'].textContent.includes('未识别'), 'active library filter pill shown');
  assert.strictEqual(scrolledToItems, true, 'filterEmbyByLibrary scrolls #emby-items-card into view');
  assert(elements['emby-items-body'].innerHTML.includes('未刮削'), 'loadEmbyItems renders 未刮削 badge for unscraped items');
  // Clicking the same library card again toggles filter off
  ctx.filterEmbyByLibrary(1);
  await new Promise(r => setImmediate(r));
  assert.strictEqual(state.embyActiveLibrary, '', 'second click clears embyActiveLibrary');
  assert.strictEqual(elements['emby-item-q'].value, '', 'second click clears #emby-item-q');
  // Clicking the 去 AI 归位 button stops propagation and opens AI 整理 -> 未识别归位
  let stopped = false;
  ctx.openAIUnrecFromLibCard({ stopPropagation: () => { stopped = true; } });
  assert.strictEqual(stopped, true, 'openAIUnrecFromLibCard stops click propagation');
  assert.strictEqual(state.activeTab, 'ai', 'openAIUnrecFromLibCard switches to ai tab');
  assert.strictEqual(state.embySub, 'unrecognized', 'openAIUnrecFromLibCard opens unrecognized subtab');

  // Core AI Feature 1: Emby unrecognized items recognition & organize (dry-run + real)
  resetLogs();
  state.activeTab = 'ai';
  state.embySub = 'unrecognized';
  state.embyAuditReport = {
    id: 'rep-unrec-1',
    summary: { unrecognized_count: 2, unrecognized_recognized_count: 1, missing_series_count: 0, education_group_count: 0 },
    unrecognized_items: [
      {
        emby_item_id: 'u1', raw_title: 'Doctor-X FINAL', item_type: 'Movie',
        library_name: '未识别', source_path: '/mnt/未识别/Doctor-X.FINAL.2024.1080p.mkv',
        unrecognized_reason: '位于 Emby「未识别」目录',
        recognized: true, suggested_title: '剧场版 X医生', year: '2024',
        media_type: 'movie', tmdb_id: '123456',
        secondary_category: '外语电影', target_path: '/mnt/外语电影/剧场版 X医生 (2024)/剧场版 X医生 (2024) - 1080p.mkv',
        confidence: 0.94, used_ai: true, ai_reason: 'AI+TMDB 识别'
      },
      {
        emby_item_id: 'disk:/mnt/未识别/mystery.mkv', raw_title: 'mystery.mkv', item_type: 'File',
        library_name: '未识别目录(磁盘)', source_path: '/mnt/未识别/mystery.mkv',
        unrecognized_reason: '未识别目录中待归位文件', recognized: false, ai_reason: '置信度不足'
      }
    ],
    missing_series: [],
    education_groups: []
  };
  elements['audit-unrec-filter'].value = 'all';
  elements['unrec-dry-run'].checked = true;
  ctx.renderEmbyAudit(state.embyAuditReport);
  assert(elements['audit-kpi-unrec'].textContent.includes('2 项'), 'unrecognized KPI count rendered');
  assert.strictEqual(elements['emby-unrec-cnt'].textContent, '(2)', 'unrecognized subtab badge rendered');
  assert(elements['audit-unrec-body'].innerHTML.includes('剧场版 X医生'), 'recognized target title rendered');
  assert(elements['audit-unrec-body'].innerHTML.includes('/mnt/外语电影/剧场版 X医生 (2024)'), 'planned media library target path rendered');
  assert(elements['audit-unrec-body'].innerHTML.includes('归位到媒体库'), 'organize button rendered');

  let unrecOrgBody = null;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/emby/analysis/unrecognized/organize' && opts && opts.method === 'POST') {
      unrecOrgBody = JSON.parse(opts.body);
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            dry_run: true, scanned: 1, organized: 1, quarantined: 0, skipped: 0, failed: 0,
            items: [{ emby_item_id: 'u1', raw_title: 'Doctor-X FINAL', source_path: '/mnt/未识别/Doctor-X.FINAL.2024.1080p.mkv', target_path: '/mnt/外语电影/剧场版 X医生 (2024)/剧场版 X医生 (2024) - 1080p.mkv', status: 'dry_run' }]
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.organizeUnrecByIdx(0);
  assert(unrecOrgBody && unrecOrgBody.dry_run === true, 'organizeUnrecByIdx passes dry_run=true');
  assert.deepStrictEqual(unrecOrgBody.item_ids, ['u1'], 'organizeUnrecByIdx passes item_ids');
  assert(elements['unrec-action-summary'].innerHTML.includes('预计归位 1'), 'unrec dry-run summary rendered');

  // Core AI Feature 3: Douban subscription AI accuracy audit + applying AI fix suggestion
  resetLogs();
  state.activeTab = 'ai';
  state.embySub = 'subcheck';
  elements['subcheck-opt-mteam'].checked = true;
  elements['subcheck-filter'].value = 'all';
  let appliedSubPut = null;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/ai/subscriptions/audit' && opts && opts.method === 'POST') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            checked_at: '2026-11-23T12:00:00Z',
            total_checked: 2, accurate_count: 1, warning_count: 0, mismatch_count: 1, rejected_torrents: 2, used_ai: true, used_tmdb: true,
            items: [
              {
                subscription_id: 31, title: '沙丘', year: '2021', media_type: 'movie', source: 'douban',
                status: 'mismatch', confidence: 0.92, used_ai: true,
                issues: ['中文短片名易匹配到 1984 老版或续集'],
                summary: 'AI 核验拦截了 2 个错误种子（含 1984 版），建议补充英文原名与 TMDB ID',
                has_suggestion: true, suggested_original_title: 'Dune', suggested_tmdb_id: '438631', suggested_keyword: 'Dune 2021',
                mteam_checked: true, mteam_total: 5, mteam_rule_matched: 3, mteam_verified_ok: 1, mteam_rejected: 2,
                candidates: [{ torrent_id: 't99', torrent_title: 'Dune.1984.1080p.BluRay', match: false, confidence: 0.95, reason: '年份不符(1984≠2021)' }]
              },
              {
                subscription_id: 32, title: '三体', year: '2023', media_type: 'tv', source: 'douban',
                status: 'accurate', confidence: 0.95, summary: '订阅元数据与搜种词准确', has_suggestion: false
              }
            ]
          }
        })
      };
    }
    if (url === '/api/v1/subscriptions/31' && opts && opts.method === 'PUT') {
      appliedSubPut = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { id: 31, title: '沙丘', original_title: 'Dune', tmdb_id: '438631' } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.runSubAudit();
  assert(elements['audit-kpi-subcheck'].textContent.includes('风险/优化 1 条'), 'subcheck risk KPI count rendered');
  assert.strictEqual(elements['ai-subcheck-cnt'].textContent, '(1)', 'subcheck tab risk badge rendered');
  assert(elements['subcheck-body'].innerHTML.includes('Dune.1984.1080p.BluRay'), 'AI rejected torrent sample rendered');
  assert(elements['subcheck-body'].innerHTML.includes('applySubAuditFixByIdx(0)'), 'one-click apply AI fix button rendered');

  state.subDirty.list = false;
  await ctx.applySubAuditFixByIdx(0);
  assert(appliedSubPut && appliedSubPut.original_title === 'Dune' && appliedSubPut.tmdb_id === '438631' && appliedSubPut.search_keyword === 'Dune 2021',
    'applySubAuditFixByIdx PUTs AI suggested fields to subscription');
  assert.strictEqual(state.subDirty.list, true, 'applySubAuditFixByIdx marks subscription list dirty');

  // 22. Poster wall, season/episode detail selector, and interactive search & pick workbench
  resetLogs();
  let savedEpPut = null;
  let createdSeasonPost = null;
  let downloadedSelectionBody = null;
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/subscriptions?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{ id: 43, title: '全职法师', year: '2016', media_type: 'anime', season: 1, total_episodes: 12, missing_episodes: [1, 2], state: 'active', source: 'manual' }],
            total: 1, page: 1, page_size: 20, total_pages: 1,
            stats: { total: 1, active: 1, completed: 0, paused: 0 }
          }
        })
      };
    }
    if (url === '/api/v1/subscriptions/43/detail') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            subscription: { id: 43, title: '全职法师', year: '2016', media_type: 'anime', season: 1, total_episodes: 12, missing_episodes: [3, 4], state: 'active', source: 'manual' },
            emby_matched: true, emby_total_episodes: 2,
            seasons: [
              { season: 1, name: '第 1 季', year: '2016', episode_count: 12, subscription_id: 43, subscription_state: 'active', missing_episodes: [3, 4], emby_episodes: [1, 2] },
              { season: 2, name: '第 2 季', year: '2017', episode_count: 12, douban_id: '27157725' }
            ],
            related_subscriptions: [{ id: 43, title: '全职法师', season: 1, total_episodes: 12, missing_episodes: [3, 4], state: 'active' }],
            downloads: [{ id: 142, subscription_id: 43, title: '全职法师', season: 1, episodes: 'S01 全季', torrent_title: 'Quan Zhi Fa Shi S01', status: 'completed', organize_error: '' }]
          }
        })
      };
    }
    if (url === '/api/v1/subscriptions/43' && opts && opts.method === 'PUT') {
      savedEpPut = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { id: 43, title: '全职法师', season: 1 } }) };
    }
    if (url === '/api/v1/subscriptions' && opts && opts.method === 'POST') {
      createdSeasonPost = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { id: 44, title: '全职法师', season: 2 } }) };
    }
    if (url === '/api/v1/subscriptions/43/preview-search' && opts && opts.method === 'POST') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            subscription_id: 43, title: '全职法师', media_type: 'anime', season: 1,
            keywords_used: ['全职法师 S01', '全职法师'],
            total_candidates: 2, matched_count: 1, recommended_count: 1,
            message: '共检索到 2 条候选，其中 1 条符合规则、推荐下载 1 条',
            candidates: [
              { torrent: { id: '711273', title: 'Quan Zhi Fa Shi S01 2016 1080p', size: 698509569, seeders: 8, free: true }, matched: true, recommended: true, episodes_label: 'S01 全季' },
              { torrent: { id: '829854', title: 'The Almighty Wizard SP S01', size: 1406871390, seeders: 10 }, matched: false, recommended: false, reject_reasons: ['特别篇 / SP / OVA / 剧场版与正片订阅不符'] }
            ]
          }
        })
      };
    }
    if (url === '/api/v1/subscriptions/43/download-torrents' && opts && opts.method === 'POST') {
      downloadedSelectionBody = JSON.parse(opts.body);
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            subscription_id: 43, title: '全职法师', submitted: 1, failed: 0, state_after: 'completed',
            message: '已成功推送 1 个种子至 qBittorrent',
            items: [{ torrent_id: '711273', torrent_title: 'Quan Zhi Fa Shi S01 2016 1080p', episodes: 'S01 全季', status: 'submitted' }]
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.loadSubscriptions();
  assert(elements['sub-wall-grid'].innerHTML.includes('sub-poster-card'), 'Poster wall renders poster cards');
  assert(elements['sub-wall-grid'].innerHTML.includes('openSubDetailModal(43)'), 'Poster card clicks into detail modal');
  assert(elements['sub-wall-grid'].innerHTML.includes('openSubSearchModal(43)'), 'Poster card opens interactive search workbench');

  await ctx.openSubDetailModal(43);
  assert(elements['sub-detail-body'].innerHTML.includes('第 1 季') && elements['sub-detail-body'].innerHTML.includes('第 2 季'), 'Detail modal renders multi-season tabs');
  assert(elements['sub-detail-body'].innerHTML.includes('toggleDetailEpisode(5)'), 'Detail modal renders interactive episode chips');
  assert(elements['sub-detail-body'].innerHTML.includes('媒体库已入库'), 'Detail modal uses VelaBox media library copy');
  assert(!elements['sub-detail-body'].innerHTML.includes('Emby'), 'Detail modal contains no legacy Emby branding');
  ctx.toggleDetailEpisode(5);
  await ctx.saveDetailSeasonEpisodes();
  assert(savedEpPut && Array.isArray(savedEpPut.missing_episodes) && savedEpPut.missing_episodes.includes(5), 'saveDetailSeasonEpisodes sends updated missing_episodes');

  ctx.selectDetailSeason(2);
  await ctx.subscribeDetailSeason(false);
  assert(createdSeasonPost && createdSeasonPost.season === 2 && createdSeasonPost.douban_id === '27157725', 'subscribeDetailSeason creates subscription for Season 2');

  await ctx.openSubSearchModal(43);
  assert(elements['sub-search-cands-body'].innerHTML.includes('Quan Zhi Fa Shi S01 2016 1080p'), 'Search workbench shows candidate torrent title');
  assert(elements['sub-search-cands-body'].innerHTML.includes('特别篇 / SP / OVA / 剧场版与正片订阅不符'), 'Search workbench explains reject reason');
  await ctx.downloadSelectedSubSearchTorrents();
  assert(downloadedSelectionBody && downloadedSelectionBody.torrents.length === 1 && downloadedSelectionBody.torrents[0].id === '711273', 'downloadSelectedSubSearchTorrents submits recommended selected torrent');
  assert(elements['sub-search-pushed-list'].innerHTML.includes('Quan Zhi Fa Shi S01 2016 1080p'), 'Search workbench displays exact pushed torrent confirmation');

  // 18. Failed organize retry/ignore controls & dashboard error line rendering
  resetLogs();
  let lastRetryReq = null;
  let lastIgnoreReq = null;
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/organizer/records?limit=8')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: [{
            created_at: '2026-11-27T15:24:18Z',
            source_type: 'qb',
            transfer_mode: 'copy',
            title: '今天是太阳雨',
            year: '2026',
            season: 1,
            episode: 1,
            status: 'failed',
            torrent_hash: 'h-sun-1',
            source_path: '/dl/ep1.mkv',
            target_path: '/mnt/国产剧/今天是太阳雨 (2026)/Season 1/今天是太阳雨 - S01E01 - 第1集.mkv',
            message: 'transfer: target already exists with different content'
          }]
        })
      };
    }
    if (url.startsWith('/api/v1/organizer/records?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{
              created_at: '2026-11-27T15:24:18Z',
              source_type: 'qb',
              transfer_mode: 'copy',
              title: '今天是太阳雨',
              year: '2026',
              season: 1,
              episode: 1,
              status: 'failed',
              torrent_hash: 'h-sun-1',
              source_path: '/dl/ep1.mkv',
              target_path: '/mnt/国产剧/今天是太阳雨 (2026)/Season 1/ep1.mkv',
              message: 'transfer: target already exists with different content'
            }],
            total: 1, page: 1, page_size: 20, total_pages: 1
          }
        })
      };
    }
    if (url.startsWith('/api/v1/qb/tasks?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{
              hash: 'h-sun-1',
              name: 'Sunshower.2026',
              source: 'subscribe',
              category: 'tv',
              progress: 1,
              state: 'stalledUP',
              organized: false,
              protected: true,
              organize_retry_count: 3,
              organize_error: 'transfer: target already exists with different content'
            }],
            total: 1, page: 1, page_size: 20, total_pages: 1
          }
        })
      };
    }
    if (url === '/api/v1/organizer/retry' && opts && opts.method === 'POST') {
      lastRetryReq = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { reset_tasks: 1, qb_summary: { organized: 1, failed: 0 } } }) };
    }
    if (url === '/api/v1/organizer/ignore' && opts && opts.method === 'POST') {
      lastIgnoreReq = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { ignored: true } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.loadDashboardRecent();
  assert(elements['dash-recent-body'].innerHTML.includes('target already exists with different content'), 'Dashboard recent table displays failure reason under target path');
  await ctx.loadOrganizeRecords();
  assert(elements['org-records-body'].innerHTML.includes('retryOrganizeRecordByIdx(0)'), 'Organize records renders retry button for failed rows');
  assert(elements['org-records-body'].innerHTML.includes('ignoreOrganizeRecordByIdx(0)'), 'Organize records renders ignore button for failed rows');
  await ctx.retryOrganizeRecordByIdx(0);
  assert(lastRetryReq && lastRetryReq.torrent_hash === 'h-sun-1' && lastRetryReq.source_path === '/dl/ep1.mkv', 'retryOrganizeRecordByIdx posts torrent_hash and source_path');
  confirmResponses.push(true);
  await ctx.ignoreOrganizeRecordByIdx(0);
  assert(lastIgnoreReq && lastIgnoreReq.torrent_hash === 'h-sun-1', 'ignoreOrganizeRecordByIdx posts torrent_hash');
  await ctx.loadQBTasks();
  assert(elements['qb-tasks-body'].innerHTML.includes('已暂停重试'), 'qB tasks shows 已暂停重试 badge when retry count >= 3');
  assert(elements['qb-tasks-body'].innerHTML.includes('retryQBTaskByIdx(0)'), 'qB tasks renders retry button');
  assert(elements['qb-tasks-body'].innerHTML.includes('ignoreQBTaskByIdx(0)'), 'qB tasks renders ignore button');

  // Auto-Update UI: sidebar pill & mobile hub dot via /healthz, styled modal confirm with backend active_tasks + Docker,
  // download cancel, coming_soon, error mapping + fallback download link, mandatory, reconnect timeout, hidden backoff.
  resetLogs();
  let cancelCalled = false;
  fetchHandler = async (url, opts) => {
    if (url === '/healthz') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { status: 'ok', version: 'v1.2.0', update_available: true } }) };
    }
    if (url === '/api/v1/system/update/check' && opts && opts.method === 'POST') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            current_version: 'v1.2.0',
            platform: 'linux-amd64',
            running_in_docker: false,
            can_self_update: true,
            status: 'available',
            update_available: true,
            last_checked_at: '2026-11-28T03:00:00Z',
            active_tasks: { organizing: 1, brushing: 2, downloading: 1, auditing: 0, total: 4 },
            latest: {
              version: '1.3.0',
              channel: 'stable',
              published_at: '2026-11-28T02:00:00Z',
              release_notes: { zh: '新增自动更新功能', en: 'Added auto update' },
              download_page_url: 'https://velacloud.app/downloads/',
              mandatory: false,
              platform: {
                status: 'available',
                sha256: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                size: 10485760
              }
            },
            progress: { bytes_downloaded: 0, total_bytes: 0, percent: 0 }
          }
        })
      };
    }
    if (url === '/api/v1/system/update/skip' && opts && opts.method === 'POST') {
      const b = JSON.parse(opts.body);
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: Object.assign({}, state.updateStatus, {
            skipped_version: b.clear ? '' : b.version,
            update_available: !!b.clear
          })
        })
      };
    }
    if (url === '/api/v1/system/update/apply' && opts && opts.method === 'POST') {
      return {
        ok: true, status: 202,
        text: async () => JSON.stringify({
          code: 0,
          data: Object.assign({}, state.updateStatus, {
            status: 'downloading',
            progress: { bytes_downloaded: 5242880, total_bytes: 10485760, percent: 50 }
          })
        })
      };
    }
    if (url === '/api/v1/system/update/cancel' && opts && opts.method === 'POST') {
      cancelCalled = true;
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: Object.assign({}, state.updateStatus, {
            status: 'available',
            canceled: true,
            progress: { bytes_downloaded: 0, total_bytes: 0, percent: 0 }
          })
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.checkHealth();
  assert.strictEqual(elements['version-badge'].textContent, 'v1.2.0', 'healthz updates version-badge');
  assert.strictEqual(elements['sidebar-update-pill'].style.display, 'inline-flex', 'sidebar update pill visible when update_available');
  assert.strictEqual(elements['cfg-nav-update-dot'].style.display, 'inline-block', 'settings nav update dot visible');
  assert.strictEqual(elements['mobile-hub-update-dot'].style.display, 'block', 'mobile hub bar update dot visible');

  await ctx.checkForUpdates();
  assert.strictEqual(elements['upd-platform'].textContent, 'linux-amd64', 'update card renders platform');
  assert.strictEqual(elements['upd-runtime-mode'].textContent, '单二进制', 'update card renders binary runtime mode');
  assert(elements['upd-release-box'].innerHTML.includes('v1.2.0 → v1.3.0'), 'update card renders version diff badge');
  assert(elements['upd-release-box'].innerHTML.includes('新增自动更新功能'), 'update card renders release notes');
  assert(elements['upd-release-box'].innerHTML.includes('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'), 'update card renders SHA-256');

  await ctx.skipSystemUpdate();
  assert.strictEqual(elements['sidebar-update-pill'].style.display, 'none', 'skipping hides sidebar update pill');
  assert.strictEqual(elements['mobile-hub-update-dot'].style.display, 'none', 'skipping hides mobile hub update dot');
  assert(elements['upd-release-box'].innerHTML.includes('取消跳过此版本'), 'skip button toggles to unskip');
  await ctx.clearSkipSystemUpdate();
  assert.strictEqual(elements['sidebar-update-pill'].style.display, 'inline-flex', 'clearing skip restores sidebar update pill');

  // Styled modal confirm flow (no raw window.confirm()) showing authoritative backend active_tasks.
  confirmPrompts.length = 0;
  const applyPromiseCancel = ctx.applySystemUpdate();
  await new Promise(r => setImmediate(r));
  assert.strictEqual(confirmPrompts.length, 0, 'applySystemUpdate must use styled modal, not raw window.confirm()');
  assert(elements['upd-confirm-modal'].classList.contains('open'), 'styled update confirm modal opened');
  assert(elements['upd-confirm-body'].innerHTML.includes('活跃刷流 2 项'), 'confirm modal displays backend active_tasks');
  ctx.resolveUpdateConfirm(false);
  await applyPromiseCancel;
  assert(!elements['upd-confirm-modal'].classList.contains('open'), 'canceling modal closes it');

  // Confirm with both Docker opt-in notice AND active_tasks shown together.
  state.updateStatus.running_in_docker = true;
  state.updateStatus.can_self_update = true;
  const applyPromiseOk = ctx.applySystemUpdate();
  await new Promise(r => setImmediate(r));
  assert(elements['upd-confirm-body'].innerHTML.includes('Docker 容器提示'), 'confirm modal displays Docker warning');
  assert(elements['upd-confirm-body'].innerHTML.includes('下载中 1 项'), 'confirm modal displays active_tasks alongside Docker warning');
  ctx.resolveUpdateConfirm(true);
  await applyPromiseOk;
  assert(elements['upd-release-box'].innerHTML.includes('50.0%'), 'update card renders download progress bar');
  assert(elements['upd-release-box'].innerHTML.includes('cancelSystemUpdate()'), 'downloading state renders Cancel button');

  // Polling backs off when document.hidden === true.
  ctx.stopUpdatePoll();
  document.hidden = true;
  ctx.startUpdatePoll();
  const hiddenTimer = activeTimers.get(state.updatePollTimer);
  assert(hiddenTimer && hiddenTimer.delay >= 4000, 'update poll backs off when document.hidden === true');
  ctx.stopUpdatePoll();
  document.hidden = false;

  // Cancel download calls POST /api/v1/system/update/cancel and restores available state.
  await ctx.cancelSystemUpdate();
  assert.strictEqual(cancelCalled, true, 'cancelSystemUpdate calls /api/v1/system/update/cancel');
  assert.strictEqual(state.updateStatus.status, 'available', 'canceling restores available status');

  // coming_soon state
  ctx.renderUpdateStatus({
    current_version: 'v1.2.0',
    platform: 'linux-arm64',
    running_in_docker: false,
    can_self_update: true,
    status: 'coming_soon',
    update_available: false,
    latest: { version: '1.3.0', release_notes: { zh: 'ARM64 即将发布' } },
    progress: {}
  });
  assert(elements['upd-status-pill'].innerHTML.includes('当前平台即将发布'), 'coming_soon status pill rendered');
  assert(elements['upd-release-box'].innerHTML.includes('https://download.velacloud.app/velabox/'), 'coming_soon shows fallback download page');
  assert(!elements['upd-release-box'].innerHTML.includes('upd-apply-btn'), 'coming_soon hides apply button');

  // mandatory update hides skip button and shows security badge
  ctx.renderUpdateStatus({
    current_version: 'v1.2.0',
    platform: 'linux-amd64',
    running_in_docker: false,
    can_self_update: true,
    status: 'available',
    update_available: true,
    latest: { version: '1.3.1', mandatory: true, release_notes: { zh: '安全修补' } },
    progress: {}
  });
  assert(elements['upd-release-box'].innerHTML.includes('重要安全更新'), 'mandatory badge rendered');
  assert(!elements['upd-release-box'].innerHTML.includes('upd-skip-btn'), 'mandatory update hides skip button');

  // error state: friendly Chinese mapping, collapsible tech detail, retry download + fallback download page even without latest
  ctx.renderUpdateStatus({
    current_version: 'v1.2.0',
    platform: 'linux-amd64',
    running_in_docker: false,
    can_self_update: true,
    status: 'error',
    update_available: false,
    latest: null,
    error: 'security violation: sha256 mismatch (expected aaa, got bbb)',
    progress: {}
  });
  assert(elements['upd-release-box'].innerHTML.includes('SHA-256 校验失败'), 'friendly Chinese error mapped');
  assert(elements['upd-release-box'].innerHTML.includes('<details class="rp-upd-err-detail">'), 'technical detail collapsible');
  assert(elements['upd-release-box'].innerHTML.includes('重试下载'), 'error state renders 重试下载 button');
  assert(elements['upd-release-box'].innerHTML.includes('https://download.velacloud.app/velabox/'), 'error state renders fallback 前往下载页');

  // pollServerBackOnline ~60s timeout shows clear rollback hint (<binary>.bak)
  ctx.stopUpdatePoll();
  state.updateStatus = {
    current_version: 'v1.2.0',
    platform: 'linux-amd64',
    running_in_docker: false,
    can_self_update: true,
    status: 'ready_to_restart',
    latest: { version: '1.3.0' },
    progress: { bytes_downloaded: 100, total_bytes: 100, percent: 100 }
  };
  fetchHandler = async () => { throw new Error('ECONNREFUSED'); };
  ctx.pollServerBackOnline('1.3.0');
  for (let i = 0; i < 45 && state.updateReconnectTimer; i++) {
    const id = state.updateReconnectTimer;
    const entry = activeTimers.get(id);
    activeTimers.delete(id);
    await entry.fn();
  }
  assert.strictEqual(state.updateReconnectTimedOut, true, 'pollServerBackOnline marks timeout after ~60s');
  assert(elements['upd-release-box'].innerHTML.includes('.bak'), 'timeout renders .bak rollback guidance');

  // Docker read-only guidance check
  state.updateReconnectTimedOut = false;
  ctx.renderUpdateStatus({
    current_version: 'v1.2.0',
    platform: 'linux-amd64',
    running_in_docker: true,
    can_self_update: false,
    self_update_hint: '请通过 docker compose pull && docker compose up -d 升级',
    status: 'available',
    update_available: true,
    latest: { version: '1.3.0', release_notes: { zh: '新版本' } },
    progress: {}
  });
  assert.strictEqual(elements['upd-runtime-mode'].textContent, 'Docker 容器', 'Docker mode displayed');
  assert(elements['upd-release-box'].innerHTML.includes('docker compose pull'), 'Docker guidance displayed');

  // =========================================================================
  // VelaCinema Media Center, Theatre Player, WebDAV Connect & >96% Disk Guard
  // =========================================================================

  // 22. Switching to cinema tab loads /api/v1/media/hub and renders Hero, Continue Watching, Next Up, Recently Added, and Collections.
  resetLogs();
  state.cinemaSub = 'home';
  state.cinemaProfiles = [];
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/media/profiles')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: [
            { id: 'default', name: '家庭默认', is_kids: false },
            { id: 'kids-1', name: '宝宝动画', is_kids: true }
          ]
        })
      };
    }
    if (url.startsWith('/api/v1/media/hub')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            profile: { id: 'default', name: '家庭默认', is_kids: false },
            stats: { movie_count: 18, series_count: 6, episode_count: 144, video_count: 3, total_bytes: 1099511627776 },
            capabilities: { ffmpeg_available: true, ffprobe_available: true, webdav_enabled: true, webdav_path: '/webdav/', webdav_auth_mode: 'credentials', webdav_username: 'family', hw_accels: ['vaapi'], active_streams: 1, active_transcodes: 0 },
            scan_status: { running: false },
            hero: [
              { id: 'mov-1', item_type: 'movie', title: '沙丘2', year: '2024', rating: 8.6, resolution: '4K', hdr_type: 'HDR10', genres: ['科幻', '冒险'], overview: '保罗·厄崔迪与弗雷曼人联手复仇。' },
              { id: 'mov-2', item_type: 'movie', title: '星际穿越', year: '2014', rating: 9.4, resolution: '4K', genres: ['科幻'], overview: '穿越虫洞寻找人类新家园。' }
            ],
            continue_watching: [
              { id: 'ep-101', item_type: 'episode', series_title: '三体', title: '第一集', season_number: 1, episode_number: 1, resolution: '4K', runtime_ms: 3600000, watch_state: { position_ms: 1800000, duration_ms: 3600000 } }
            ],
            next_up: [
              { id: 'ep-102', item_type: 'episode', series_title: '三体', title: '第二集', season_number: 1, episode_number: 2, resolution: '4K' }
            ],
            recently_added: [
              { id: 'mov-1', item_type: 'movie', title: '沙丘2', year: '2024', rating: 8.6, resolution: '4K', hdr_type: 'HDR10', version_count: 2, watch_state: { keep_forever: true } }
            ],
            top_rated: [
              { id: 'mov-2', item_type: 'movie', title: '星际穿越', year: '2014', rating: 9.4, resolution: '4K' }
            ],
            watchlist: [
              { id: 'mov-1', item_type: 'movie', title: '沙丘2', year: '2024', watch_state: { in_watchlist: true } }
            ],
            collections: [
              { id: 'smart:4k', name: '4K 超清影院', kind: 'smart', item_count: 12, overview: '自动汇聚全部 4K 超清影视' },
              { id: 'set-dune', name: '沙丘系列', kind: 'tmdb_set', item_count: 2, overview: 'TMDB 官方系列合集' }
            ]
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  ctx.switchTab('cinema');
  await new Promise(r => setImmediate(r));
  await new Promise(r => setImmediate(r));
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/media/hub')), 'switchTab(cinema) fetches /api/v1/media/hub');
  assert(elements['cinema-hero-wrap'].innerHTML.includes('沙丘2'), 'Hero Spotlight renders title');
  assert(elements['cinema-hero-wrap'].innerHTML.includes('/api/v1/media/artwork/mov-1/backdrop?size=w1280'), 'Hero Spotlight renders backdrop URL');
  ctx.cinemaHeroStep(1);
  assert(elements['cinema-hero-wrap'].innerHTML.includes('星际穿越'), 'cinemaHeroStep(1) advances Hero Spotlight');
  assert.strictEqual(elements['cinema-continue-section'].style.display, 'flex', 'Continue Watching section visible');
  assert(elements['cinema-continue-row'].innerHTML.includes('三体') && elements['cinema-continue-row'].innerHTML.includes('S01E01'), 'Continue Watching renders series & episode code');
  assert.strictEqual(elements['cinema-nextup-section'].style.display, 'flex', 'Next Up section visible');
  assert(elements['cinema-nextup-row'].innerHTML.includes('S01E02'), 'Next Up renders next episode');
  assert(elements['cinema-recent-grid'].innerHTML.includes('沙丘2') && elements['cinema-recent-grid'].innerHTML.includes('🛡️'), 'Recently Added renders poster and keep_forever lock badge');
  assert(elements['cinema-collections-grid'].innerHTML.includes('4K 超清影院') && elements['cinema-collections-grid'].innerHTML.includes('沙丘系列'), 'Collections rendered from hub');
  assert.strictEqual(elements['cinema-cap-pill'].textContent, 'FFmpeg Remux 就绪', 'Capability pill reflects ffmpeg_available');
  assert.strictEqual(elements['nav-cinema-cnt'].textContent, '27', 'Sidebar cinema badge shows total items');

  // 23. Switching to library subtab paginates /api/v1/media/items with filters.
  resetLogs();
  elements['cinema-filter-type'].value = 'movie';
  elements['cinema-filter-res'].value = '4K';
  elements['cinema-filter-watch'].value = 'locked';
  elements['cinema-filter-sort'].value = 'rating_desc';
  elements['cinema-search-input'].value = '沙丘';
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/media/libraries')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [{ id: 'lib-mov', name: '电影库', media_type: 'movie', item_count: 18 }] }) };
    }
    if (url.startsWith('/api/v1/media/items?')) {
      const u = new URL('http://localhost' + url);
      const p = Number(u.searchParams.get('page') || 1);
      assert.strictEqual(u.searchParams.get('item_type'), 'movie', 'library passes item_type filter');
      assert.strictEqual(u.searchParams.get('resolution'), '4K', 'library passes resolution filter');
      assert.strictEqual(u.searchParams.get('watch_filter'), 'locked', 'library passes watch_filter');
      assert.strictEqual(u.searchParams.get('sort'), 'rating_desc', 'library passes sort');
      assert.strictEqual(u.searchParams.get('q'), '沙丘', 'library passes search query');
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            items: [{ id: 'mov-p' + p, item_type: 'movie', title: '沙丘 第' + p + '页', year: '2024', resolution: '4K' }],
            total: 48, page: p, page_size: 24, total_pages: 2
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  ctx.switchCinemaSub('library');
  await new Promise(r => setImmediate(r));
  await new Promise(r => setImmediate(r));
  assert(elements['cinema-lib-pills'].innerHTML.includes('电影库'), 'Library pills rendered');
  assert(elements['cinema-library-grid'].innerHTML.includes('沙丘 第1页'), 'Library page 1 items rendered');
  assert(elements['cinema-items-pager'].innerHTML.includes('第 1 / 2 页'), 'Library pager rendered');
  ctx.goPagerPage('cinemaItems', 2);
  await new Promise(r => setImmediate(r));
  assert(elements['cinema-library-grid'].innerHTML.includes('沙丘 第2页'), 'Library pager advanced to page 2');

  // 24. Detail modal -> keep_forever lock flag -> Theatre Player -> Subtitle offset reload -> Progress flush on close.
  resetLogs();
  let stateTogglePayload = null;
  let progressPayloads = [];
  const appendedTracks = [];
  elements['cinema-video'].appendChild = (node) => { appendedTracks.push(node); return node; };
  elements['cinema-video'].querySelectorAll = () => [];
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/media/items/mov-1?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: {
              id: 'mov-1', item_type: 'movie', title: '沙丘2', original_title: 'Dune: Part Two', year: '2024', rating: 8.6,
              runtime_ms: 9960000, resolution: '4K', hdr_type: 'HDR10', genres: ['科幻'],
              overview: '史诗级续作', cast: [{ name: 'Timothée Chalamet', character: 'Paul Atreides' }],
              watch_state: { watched: false, favorited: false, in_watchlist: false, keep_forever: false },
              files: [
                { id: 'f-4k', path: '/media/movies/Dune.2.2024.2160p.mkv', size: 25000000000, version_label: '4K HDR Remux', container: 'mkv', video_codec: 'hevc', width: 3840, height: 2160, hdr_type: 'HDR10', audio_codec: 'truehd', audio_channels: 8 }
              ],
              subtitles: [{ id: 'sub-zh', format: 'srt', language: 'zh', title: '简体中文', source: 'external', is_default: true }]
            },
            external_players: [
              { id: 'infuse', name: 'Infuse', url: 'infuse://x-callback-url/play?url=http%3A%2F%2Flocalhost%3A3000%2Fstream', platform: 'Apple' },
              { id: 'iina', name: 'IINA', url: 'iina://weblink?url=http%3A%2F%2Flocalhost%3A3000%2Fstream', platform: 'macOS' },
              { id: 'vlc', name: 'VLC', url: 'vlc://http://localhost:3000/stream', platform: 'All' }
            ]
          }
        })
      };
    }
    if (url === '/api/v1/media/items/mov-1/state' && opts && opts.method === 'POST') {
      stateTogglePayload = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: Object.assign({ watched: false, favorited: false, in_watchlist: false }, stateTogglePayload) }) };
    }
    if (url.startsWith('/api/v1/media/items/mov-1/playinfo')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: { id: 'mov-1', item_type: 'movie', title: '沙丘2', runtime_ms: 9960000 },
            selected_file: { id: 'f-4k', path: '/media/movies/Dune.2.2024.2160p.mkv', duration_ms: 9960000 },
            files: [{ id: 'f-4k', version_label: '4K HDR Remux' }],
            subtitles: [{ id: 'sub-zh', format: 'srt', language: 'zh', title: '简体中文', source: 'external', is_default: true }],
            markers: [{ item_id: 'mov-1', kind: 'intro', start_ms: 10000, end_ms: 95000, source: 'chapter' }],
            watch_state: { position_ms: 120000, duration_ms: 9960000, watched: false },
            direct_play_url: '/api/v1/media/stream/f-4k?token=tok123',
            direct_remux_url: '/api/v1/media/remux/f-4k.mp4?token=tok123',
            hls_remux_url: '/api/v1/media/hls/f-4k/index.m3u8?token=tok123',
            m3u_url: '/api/v1/media/items/mov-1/playlist.m3u?token=tok123',
            stream_token: 'tok123',
            browser_direct_hint: 'remux_recommended',
            browser_direct_note: '检测到 MKV 封装容器与 TRUEHD 音轨，建议使用 HLS Remux 或外部播放器',
            can_remux: true,
            external_players: [
              { id: 'infuse', name: 'Infuse', url: 'infuse://x-callback-url/play?url=x', platform: 'Apple' },
              { id: 'iina', name: 'IINA', url: 'iina://weblink?url=x', platform: 'macOS' }
            ]
          }
        })
      };
    }
    if (url === '/api/v1/media/progress' && opts && opts.method === 'POST') {
      progressPayloads.push(JSON.parse(opts.body));
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.openCinemaDetail('mov-1');
  assert(elements['cinema-detail-modal'].classList.contains('open'), 'Detail modal opened');
  assert(elements['cinema-detail-body'].innerHTML.includes('Timothée Chalamet'), 'Detail renders cast');
  assert(elements['cinema-detail-body'].innerHTML.includes('infuse://x-callback-url/play'), 'Detail renders external player deep links');
  await ctx.toggleCinemaItemFlag('mov-1', 'keep_forever');
  assert.strictEqual(stateTogglePayload.keep_forever, true, 'keep_forever lock flag posted to /state');
  assert(elements['cinema-detail-body'].innerHTML.includes('已锁定永不清理'), 'Detail UI reflects keep_forever lock');

  await ctx.openCinemaPlayer('mov-1');
  assert(elements['cinema-player-modal'].classList.contains('open'), 'Theatre player modal opened');
  assert.strictEqual(elements['cinema-video'].src, '/api/v1/media/stream/f-4k?token=tok123', 'Video src set to Direct Play URL');
  assert.strictEqual(elements['player-compat-banner'].style.display, 'flex', 'Compatibility banner shown for remux_recommended');
  assert(elements['player-compat-banner'].innerHTML.includes('switchPlayerToRemux()'), 'Compatibility banner offers 1-click Remux');
  assert(elements['player-compat-banner'].innerHTML.includes('dismissPlayerCompatBanner()'), 'Compatibility banner offers dismiss × button');
  assert.strictEqual(elements['player-mark-intro-btn'].style.display, 'none', 'Mark intro button hidden for movies');
  assert(appendedTracks.length >= 1 && appendedTracks[appendedTracks.length - 1].src.includes('/api/v1/media/subtitles/sub-zh.vtt'), 'Default WebVTT subtitle loaded');

  // Adjust subtitle offset and verify reloaded track has ?offset_ms=...
  ctx.adjustPlayerSubOffset(500);
  assert.strictEqual(elements['player-sub-offset-val'].textContent, '+500 ms', 'Subtitle offset label updated');
  assert(appendedTracks[appendedTracks.length - 1].src.includes('offset_ms=500'), 'WebVTT track reloaded with offset_ms=500');
  ctx.adjustPlayerSubOffset(-100);
  assert(appendedTracks[appendedTracks.length - 1].src.includes('offset_ms=400'), 'WebVTT track reloaded with cumulative offset_ms=400');

  // Dynamic cue style update
  elements['player-sub-size'].value = '1.45';
  elements['player-sub-bg'].value = '0.92';
  ctx.applyPlayerSubStyle();
  assert(elements['cinema-cue-style'].textContent.includes('1.45rem') && elements['cinema-cue-style'].textContent.includes('0.92'), '::cue style updated dynamically');

  // Skip intro marker triggers & seeks past intro
  elements['cinema-video'].currentTime = 30;
  elements['cinema-video'].duration = 9960;
  ctx.handlePlayerTimeUpdate();
  assert.strictEqual(elements['player-skip-btn'].style.display, 'inline-flex', 'Skip intro button appears inside intro window');
  ctx.triggerPlayerSkip();
  assert.strictEqual(elements['cinema-video'].currentTime, 95, 'triggerPlayerSkip seeks to intro end');

  // Closing player flushes playback progress with event=stop
  ctx.closeCinemaPlayer();
  await new Promise(r => setImmediate(r));
  assert(!elements['cinema-player-modal'].classList.contains('open'), 'Player modal closed');
  assert(progressPayloads.some(p => p.item_id === 'mov-1' && p.event === 'stop' && p.position_ms === 95000), 'closeCinemaPlayer flushes watch progress');

  // 25. Dashboard renders Disk Space Guard (>96% critical + circuit breaker) and Dry-Run preview.
  resetLogs();
  let cleanupReqBody = null;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/dashboard') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            uptime_sec: 900,
            modules: { media: true, storage_guard: true, brush: true },
            media: { enabled: true, stats: { movie_count: 18, series_count: 6, video_count: 3 } },
            storage_guard: {
              enabled: true,
              running: false,
              trigger_percent: 96,
              target_percent: 90,
              warn_percent: 90,
              any_circuit_open: true,
              total_freed_all_time: 107374182400,
              mounts: [
                { mount_point: '/mnt/user', managed_paths: ['/media/movies', '/downloads'], total_bytes: 10000000000000, used_bytes: 9740000000000, free_bytes: 260000000000, used_percent: 97.4, warn_percent: 90, trigger_percent: 96, target_percent: 90, status: 'critical', circuit_open: true },
                { mount_point: '/mnt/cache', managed_paths: ['/config'], total_bytes: 1000000000000, used_bytes: 720000000000, free_bytes: 280000000000, used_percent: 72.0, warn_percent: 90, trigger_percent: 96, target_percent: 90, status: 'ok', circuit_open: false }
              ],
              last_report: {
                id: 'rep-1', trigger: 'auto', dry_run: false, total_freed_bytes: 53687091200, deleted_count: 4, skipped_count: 2, summary: '已释放 50.00 GB 空间'
              }
            }
          }
        })
      };
    }
    if (url === '/api/v1/storage/cleanup' && opts && opts.method === 'POST') {
      cleanupReqBody = JSON.parse(opts.body);
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            id: 'dry-1', trigger: 'dry_run', dry_run: true,
            total_freed_bytes: 32212254720, deleted_count: 0, would_delete_count: 2, skipped_count: 1, error_count: 0,
            summary: '演练完成：预计可释放 30.00 GB',
            items: [
              { tier: 2, category: 'brush', path: '/downloads/brush/pack.mkv', title: 'Brush Pack', size_bytes: 32212254720, reclaimable_bytes: 32212254720, action: 'would_delete' },
              { tier: 4, category: 'watched', path: '/media/movies/Dune.2.mkv', title: '沙丘2', size_bytes: 25000000000, reclaimable_bytes: 0, action: 'skipped_protected', reason: 'keep_forever' }
            ]
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.loadDashboard();
  assert(elements['storage-status-pill'].innerHTML.includes('熔断保护中'), 'Storage Guard pill shows circuit-breaker status');
  assert.strictEqual(elements['storage-threshold-pill'].textContent, '>96% 自动释放至 90%', 'Storage Guard threshold badge rendered');
  assert(elements['storage-mounts-list'].innerHTML.includes('97.4%'), 'Critical >96% mount percentage rendered');
  assert(elements['storage-mounts-list'].innerHTML.includes('vc-sg-mount crit'), 'Critical mount styled with crit class');
  assert(elements['storage-mounts-list'].innerHTML.includes('data-pct="96%"'), 'Mount bar includes 96% threshold marker');
  assert(elements['storage-logs-list'].innerHTML.includes('已释放 50.00 GB 空间'), 'Last cleanup report rendered in logs list');

  await ctx.runStorageCleanup(true);
  assert.deepStrictEqual(cleanupReqBody, { dry_run: true, force: true }, 'Dry-Run posts {dry_run:true, force:true} to /api/v1/storage/cleanup');
  assert.strictEqual(elements['storage-dryrun-box'].style.display, 'flex', 'Dry-Run preview box visible');
  assert(elements['storage-dryrun-box'].innerHTML.includes('命中 2 项'), 'Dry-Run preview uses would_delete_count instead of deleted_count=0');
  assert(elements['storage-dryrun-box'].innerHTML.includes('Brush Pack') && elements['storage-dryrun-box'].innerHTML.includes('跳过(锁定/收藏保护)'), 'Dry-Run preview lists reclaimable and protected items');
  assert(fetchCalls.some(c => c.url.startsWith('/api/v1/storage/logs')), 'Dry-Run refreshes storage logs');

  // Verify 2-decimal precision near threshold (96.04% -> 96.04%, not 96.0%), global dry_run pill, and >30 item truncation notice
  ctx.renderStorageGuard({
    enabled: true, dry_run: true, trigger_percent: 96, target_percent: 90, warn_percent: 90,
    mounts: [{ mount_point: '/mnt/disk1', total_bytes: 1000, used_bytes: 960, free_bytes: 40, used_percent: 96.04, trigger_percent: 96, warn_percent: 90, status: 'critical' }]
  });
  assert.strictEqual(elements['storage-dryrun-mode-pill'].style.display, 'inline-flex', 'Global dry_run indicator visible when storage_guard.dry_run=true');
  assert(elements['storage-mounts-list'].innerHTML.includes('96.04%'), 'Preserves 2 decimals when used_percent=96.04 > 96');
  const manyCleanupItems = Array.from({ length: 35 }, (_, i) => ({ tier: 2, category: 'brush', path: '/dl/' + i + '.mkv', title: 'Item ' + i, size_bytes: 100, reclaimable_bytes: 100, action: 'would_delete' }));
  ctx.renderStorageDryRunBox({ dry_run: true, total_freed_bytes: 3500, deleted_count: 0, would_delete_count: 35, skipped_count: 0, items: manyCleanupItems });
  assert(elements['storage-dryrun-box'].innerHTML.includes('仅展示前 30 项，共 35 项'), 'Shows truncation notice when items.length > 30');

  // 26. System Config loads & saves media and storage_guard fields while preserving untouched custom_libraries.
  resetLogs();
  state.configObj = {
    server: { host: '0.0.0.0', port: 3000 },
    media: {
      enabled: true, scan_interval_minutes: 45, write_nfo: true, artwork_cache_max_mb: 2048,
      webdav_enabled: true, webdav_username: 'family', webdav_password: '***', webdav_allow_anonymous: false,
      ffmpeg_path: '/usr/bin/ffmpeg', ffprobe_path: '/usr/bin/ffprobe', enable_transcode: true,
      max_transcode_sessions: 3, watched_threshold_pct: 85,
      custom_libraries: [{ id: 'custom-1', name: '纪录片', media_type: 'movie', paths: ['/media/docs'], enabled: true }]
    },
    storage_guard: {
      enabled: true, check_interval_minutes: 15, trigger_percent: 96, target_percent: 88, warn_percent: 90,
      dry_run: false, clean_caches: true, clean_quarantine: true, quarantine_retain_days: 5,
      clean_brush_torrents: true, clean_duplicate_versions: true, clean_watched_media: true,
      clean_old_unwatched_media: false, min_watched_age_days: 10, min_unwatched_age_days: 45,
      protect_favorites: true, watch_paths: ['/media/movies', '/downloads']
    }
  };
  ctx.fillConfigForm(state.configObj);
  assert.strictEqual(String(elements['cfg-media-scan-min'].value), '45', 'cfg-media-scan-min filled');
  assert.strictEqual(elements['cfg-media-webdav-user'].value, 'family', 'cfg-media-webdav-user filled');
  assert.strictEqual(String(elements['cfg-sg-trigger'].value), '96', 'cfg-sg-trigger filled');
  assert.strictEqual(elements['cfg-sg-paths'].value, '/media/movies\n/downloads', 'cfg-sg-paths filled');

  elements['cfg-media-scan-min'].value = '30.9';
  elements['cfg-media-webdav-anon'].checked = true;
  elements['cfg-sg-trigger'].value = '95.5';
  elements['cfg-sg-unwatched'].checked = true;
  elements['cfg-sg-paths'].value = '/media/movies, /media/tv\n/downloads';
  let savedConfigPayload = null;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/config' && opts && opts.method === 'PUT') {
      savedConfigPayload = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: savedConfigPayload }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  state.cfgPanel = 'media';
  await ctx.saveConfig();
  assert(savedConfigPayload && savedConfigPayload.media, 'saveConfig includes media block');
  assert.strictEqual(savedConfigPayload.media.scan_interval_minutes, 30, 'media.scan_interval_minutes truncated to int');
  assert.strictEqual(savedConfigPayload.media.webdav_allow_anonymous, true, 'media.webdav_allow_anonymous saved');
  assert.strictEqual(savedConfigPayload.media.custom_libraries.length, 1, 'media.custom_libraries preserved untouched');
  assert.strictEqual(savedConfigPayload.storage_guard.trigger_percent, 95.5, 'storage_guard.trigger_percent float saved');
  assert.strictEqual(savedConfigPayload.storage_guard.clean_old_unwatched_media, true, 'storage_guard.clean_old_unwatched_media saved');
  assert.deepStrictEqual(savedConfigPayload.storage_guard.watch_paths, ['/media/movies', '/media/tv', '/downloads'], 'storage_guard.watch_paths parsed from comma/newline');

  // 27. Multi-client Connect tab populates WebDAV URL, webdav_auth_mode guidance, and streaming diagnostics.
  resetLogs();
  fetchHandler = async (url) => {
    if (url === '/api/v1/media/capabilities') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: { ffmpeg_available: false, ffprobe_available: false, webdav_enabled: true, webdav_path: '/webdav/', webdav_auth_mode: 'credentials', webdav_username: 'family', hw_accels: [], active_streams: 2, active_transcodes: 0 }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  ctx.switchCinemaSub('connect');
  await new Promise(r => setImmediate(r));
  assert.strictEqual(elements['cinema-webdav-url'].value, 'http://localhost:3000/webdav/', 'Connect tab sets WebDAV URL with /webdav/');
  assert.strictEqual(elements['cinema-webdav-auth-pill'].style.display, 'inline-flex', 'WebDAV auth mode pill visible');
  assert(elements['cinema-webdav-auth-pill'].textContent.includes('账号密码鉴权') && elements['cinema-webdav-auth-pill'].textContent.includes('family'), 'WebDAV auth pill displays credentials + username');
  assert(elements['cinema-webdav-hint'].textContent.includes('Infuse / VidHub / Kodi') && elements['cinema-webdav-hint'].textContent.includes('family'), 'WebDAV hint gives credential guidance');
  assert(elements['cinema-diag-body'].innerHTML.includes('sendfile') && elements['cinema-diag-body'].innerHTML.includes('未检测到'), 'Connect tab renders diagnostics & FFmpeg tip');
  // Verify remaining webdav_auth_mode states: api_key, anonymous, locked
  ctx.renderCinemaConnect({ webdav_enabled: true, webdav_path: '/webdav/', webdav_auth_mode: 'api_key', webdav_username: 'velabox' });
  assert(elements['cinema-webdav-auth-pill'].textContent.includes('API Key') && elements['cinema-webdav-hint'].textContent.includes('server.api_key'), 'WebDAV api_key auth mode guidance');
  ctx.renderCinemaConnect({ webdav_enabled: true, webdav_path: '/webdav/', webdav_auth_mode: 'anonymous' });
  assert(elements['cinema-webdav-auth-pill'].textContent.includes('匿名') && elements['cinema-webdav-hint'].textContent.includes('留空'), 'WebDAV anonymous auth mode guidance');
  ctx.renderCinemaConnect({ webdav_enabled: true, webdav_path: '/webdav/', webdav_auth_mode: 'locked' });
  assert(elements['cinema-webdav-auth-pill'].textContent.includes('已锁定') && elements['cinema-webdav-hint'].textContent.includes('安全锁定'), 'WebDAV locked auth mode guidance');

  // 28. Artwork Auth (cinemaArtworkUrl & proxyPosterSrc & subtitle apikey fallback).
  state.apiKey = 'test-key';
  assert.strictEqual(ctx.cinemaArtworkUrl('mov-1', 'poster', 'w342'), '/api/v1/media/artwork/mov-1/poster?size=w342&apikey=test-key', 'cinemaArtworkUrl appends size and apikey');
  assert.strictEqual(ctx.cinemaArtworkUrl('mov-1', 'backdrop', ''), '/api/v1/media/artwork/mov-1/backdrop?apikey=test-key', 'cinemaArtworkUrl appends apikey without size');
  assert.strictEqual(ctx.proxyPosterSrc('https://img.example/a.jpg'), '/api/v1/poster?url=https%3A%2F%2Fimg.example%2Fa.jpg&apikey=test-key', 'proxyPosterSrc uses &apikey= without double ?');
  state.playerInfo = { item: { id: 'mov-1' }, stream_token: '' };
  state.playerSubId = 'sub-1';
  elements['player-sub-select'].value = 'sub-1';
  ctx.applyPlayerSubtitle();
  assert(state.playerActiveSubUrl.includes('apikey=test-key'), 'applyPlayerSubtitle falls back to apikey when stream_token missing');
  state.apiKey = '';
  state.playerInfo = null;

  // 29. triggerMediaScan sends { async: true, hydrate: ... } and seamlessly attaches to polling on HTTP 409.
  resetLogs();
  activeTimers.clear();
  state.activeTab = 'cinema';
  state.cinemaScanPollTimer = null;
  let scanBodySent = null;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/media/scan' && opts && opts.method === 'POST') {
      scanBodySent = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { running: true, phase: 'scanning', scanned_files: 12 } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.triggerMediaScan(true);
  assert.deepStrictEqual(scanBodySent, { async: true, hydrate: true, force: false }, 'triggerMediaScan(true) sends async=true, hydrate=true, force=false');
  assert(state.cinemaScanPollTimer !== null, 'triggerMediaScan starts scan poll');
  ctx.stopCinemaScanPoll();

  resetLogs();
  fetchHandler = async (url) => {
    if (url === '/api/v1/media/scan') {
      return { ok: false, status: 409, text: async () => JSON.stringify({ code: 409, message: 'media scan already running' }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.triggerMediaScan(false);
  assert(state.cinemaScanPollTimer !== null, 'HTTP 409 on triggerMediaScan attaches seamlessly to scan poll');
  assert(!toasts.some(x => x.cls.includes('err')), 'HTTP 409 does not emit error toast');
  ctx.stopCinemaScanPoll();

  // 30. Season 0 Specials tab click, Detail version switch (subtitle filter + playinfo external_players), Related items & Episode Back button.
  resetLogs();
  let versionPlayinfoUrl = '';
  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/media/items/ser-sp?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: { id: 'ser-sp', item_type: 'series', title: '测试剧集', year: '2025' },
            seasons: [
              { id: 's-0', item_type: 'season', season_number: 0, title: '特别篇', episode_count: 1 },
              { id: 's-1', item_type: 'season', season_number: 1, title: '第 1 季', episode_count: 1 }
            ],
            episodes: [
              { id: 'ep-s0e1', item_type: 'episode', series_id: 'ser-sp', season_number: 0, episode_number: 1, title: 'OVA 特别篇' },
              { id: 'ep-s1e1', item_type: 'episode', series_id: 'ser-sp', season_number: 1, episode_number: 1, title: '正片第一集' }
            ],
            related: [
              { id: 'mov-rel-1', item_type: 'movie', title: '关联推荐电影', year: '2024', rating: 8.2 }
            ]
          }
        })
      };
    }
    if (url.startsWith('/api/v1/media/items/ep-s0e1?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: { id: 'ep-s0e1', item_type: 'episode', series_id: 'ser-sp', series_title: '测试剧集', season_number: 0, episode_number: 1, title: 'OVA 特别篇', files: [] }
          }
        })
      };
    }
    if (url.startsWith('/api/v1/media/items/mov-mv?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: {
              id: 'mov-mv', item_type: 'movie', title: '多版本测试',
              files: [
                { id: 'f-4k', version_label: '4K Remux', size: 20000000000 },
                { id: 'f-1080', version_label: '1080p WEB-DL', size: 5000000000 }
              ],
              subtitles: [
                { id: 'sub-4k', file_id: 'f-4k', format: 'srt', title: '4K专有字幕', source: 'external' },
                { id: 'sub-1080', file_id: 'f-1080', format: 'ass', title: '1080专有字幕', source: 'external' }
              ]
            },
            external_players: [{ id: 'infuse', name: 'Infuse', url: 'infuse://f-4k' }]
          }
        })
      };
    }
    if (url.startsWith('/api/v1/media/items/mov-mv/playinfo?')) {
      versionPlayinfoUrl = url;
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            external_players: [{ id: 'infuse', name: 'Infuse', url: 'infuse://f-1080-updated' }]
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.openCinemaDetail('ser-sp');
  assert(elements['cinema-detail-body'].innerHTML.includes('相关推荐') && elements['cinema-detail-body'].innerHTML.includes('关联推荐电影'), 'Detail renders related items section');
  ctx.selectCinemaDetailSeason(0);
  assert.strictEqual(state.cinemaDetailSeason, 0, 'selectCinemaDetailSeason(0) selects Season 0 Specials (not fallback 1)');
  assert(elements['cinema-detail-body'].innerHTML.includes('OVA 特别篇') && elements['cinema-detail-body'].innerHTML.includes('S00E01'), 'Season 0 Specials episode rendered');
  assert(!elements['cinema-detail-body'].innerHTML.includes('正片第一集'), 'Season 1 episode excluded when Season 0 selected');
  await ctx.openCinemaDetail('ep-s0e1', 'ser-sp');
  assert(elements['cinema-detail-body'].innerHTML.includes('← 返回剧集'), 'Episode detail renders Back to Series button');

  await ctx.openCinemaDetail('mov-mv');
  assert(elements['cinema-detail-body'].innerHTML.includes('4K专有字幕') && !elements['cinema-detail-body'].innerHTML.includes('1080专有字幕'), 'Initial version filters subtitles for f-4k');
  await ctx.selectCinemaDetailVersion(1);
  assert(versionPlayinfoUrl.includes('file_id=f-1080'), 'selectCinemaDetailVersion refreshes playinfo with file_id=f-1080');
  assert(elements['cinema-detail-body'].innerHTML.includes('1080专有字幕') && !elements['cinema-detail-body'].innerHTML.includes('4K专有字幕'), 'Version switch filters subtitles for f-1080');
  assert(elements['cinema-detail-body'].innerHTML.includes('infuse://f-1080-updated'), 'Version switch updates external_players deep links');
  ctx.closeModal('cinema-detail-modal');

  // 31. Embedded/bitmap subtitle exclusion from auto-select, cross-browser Remux, and teardownCinemaPlayer awaiting progress flush before Hub refresh.
  resetLogs();
  state.activeTab = 'cinema';
  state.cinemaSub = 'home';
  state.cinemaCapabilities = { ffmpeg_available: false };
  elements['cinema-video'].canPlayType = () => ''; // Simulate Chrome (no native HLS)
  let resolveProgressFlush = null;
  let hubFetchedDuringTeardown = false;
  let progressResolved = false;
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/media/items/ep-sub/playinfo')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: { id: 'ep-sub', item_type: 'episode', title: '测试集', season_number: 1, episode_number: 2, runtime_ms: 2400000 },
            selected_file: { id: 'f-ep', duration_ms: 2400000 },
            files: [{ id: 'f-ep', version_label: '1080p' }],
            subtitles: [
              { id: 'sub-emb', format: 'ass', language: 'zh', title: '内封中字', source: 'embedded', is_default: true },
              { id: 'sub-pgs', format: 'sup', language: 'zh', title: '图形字幕', source: 'external', is_default: true }
            ],
            next_episode: { id: 'ep-next', season_number: 1, episode_number: 3, title: '第三集' },
            direct_play_url: '/api/v1/media/stream/f-ep?token=t1',
            direct_remux_url: '/api/v1/media/remux/f-ep.mp4?token=t1',
            hls_remux_url: '/api/v1/media/hls/f-ep/index.m3u8?token=t1',
            stream_token: 't1',
            browser_direct_hint: 'remux_recommended',
            can_remux: true,
            external_players: [{ id: 'iina', name: 'IINA', url: 'iina://x' }]
          }
        })
      };
    }
    if (url === '/api/v1/media/progress' && opts && opts.method === 'POST') {
      await new Promise(r => { resolveProgressFlush = r; });
      progressResolved = true;
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
    }
    if (url.startsWith('/api/v1/media/hub')) {
      hubFetchedDuringTeardown = true;
      assert.strictEqual(progressResolved, true, 'teardownCinemaPlayer must await progress flush BEFORE refreshing Cinema Hub');
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { stats: { movie_count: 1 }, hero: [], recently_added: [] } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.openCinemaPlayer('ep-sub');
  assert.strictEqual(state.playerSubId, '', 'Embedded/bitmap subtitles excluded from auto-select when ffmpeg unavailable');
  assert(elements['player-sub-select'].innerHTML.includes('disabled') && elements['player-sub-select'].innerHTML.includes('(仅外部播放器支持)'), 'Unplayable subtitles disabled with external player hint');
  assert.strictEqual(elements['player-mark-intro-btn'].style.display, 'inline-flex', 'Mark intro button shown on episodes');

  // Cross-browser Remux: Chrome prefers direct_remux_url with ?start=...; Safari prefers hls_remux_url; hides Remux button when neither playable
  elements['cinema-video'].currentTime = 45;
  ctx.switchPlayerToRemux();
  assert(elements['cinema-video'].src.includes('/api/v1/media/remux/f-ep.mp4?token=t1&start=45'), 'Chrome remux selects direct_remux_url with start=45');
  elements['cinema-video'].canPlayType = (m) => m === 'application/vnd.apple.mpegurl' ? 'maybe' : '';
  ctx.switchPlayerToRemux();
  assert(elements['cinema-video'].src.includes('/api/v1/media/hls/f-ep/index.m3u8?token=t1&start=45'), 'Safari remux selects hls_remux_url with start=45');
  elements['cinema-video'].canPlayType = () => '';
  state.playerMode = 'direct';
  state.playerInfo.direct_remux_url = '';
  ctx.renderPlayerCompatBanner('');
  assert(!elements['player-compat-banner'].innerHTML.includes('switchPlayerToRemux()'), 'Hides Remux button when browser cannot play available remux stream');
  assert(elements['player-compat-banner'].innerHTML.includes('IINA'), 'Guides directly to external player when remux unplayable');

  // Next-up reminder card defaults to shown, hides skip button, can be toggled off/on without cancelling auto-next,
  // and does not start an 8s countdown on ended when auto-next is off.
  assert.strictEqual(state.playerNextPromptEnabled, true, 'Next-episode reminder prompt defaults to shown');
  assert.strictEqual(elements['player-nextprompt-btn'].textContent, '下集提醒: 开', 'HUD reminder toggle shows 下集提醒: 开 by default');
  state.playerInfo.markers = [{ item_id: 'ep-sub', kind: 'credits', start_ms: 2370000, end_ms: 2400000 }];
  elements['cinema-video'].currentTime = 2380;
  elements['cinema-video'].duration = 2400;
  ctx.handlePlayerTimeUpdate();
  assert.strictEqual(elements['player-next-card'].style.display, 'block', 'Next card shown in final 30s when reminder enabled');
  assert.strictEqual(elements['player-next-kicker'].textContent, '即将自动播放下一集', 'Next card kicker indicates upcoming auto-next');
  assert.strictEqual(elements['player-skip-btn'].style.display, 'none', 'Skip button hidden whenever Next card is visible');

  ctx.disablePlayerNextPrompt();
  assert.strictEqual(state.playerNextPromptEnabled, false, 'disablePlayerNextPrompt disables reminder window');
  assert.strictEqual(localStorage.getItem('velabox_next_prompt'), '0', 'velabox_next_prompt persisted as 0');
  assert.strictEqual(elements['player-nextprompt-btn'].textContent, '下集提醒: 关', 'HUD reminder toggle updates to 下集提醒: 关');
  assert.strictEqual(elements['player-next-card'].style.display, 'none', 'Disabling reminder immediately hides Next card');
  assert.strictEqual(elements['player-skip-btn'].style.display, 'inline-flex', 'Hiding reminder allows credits skip button to show');
  assert.strictEqual(state.playerNextCanceled, false, 'Disabling reminder window does not cancel auto-next');

  // With auto-next off and reminder off, ended keeps card hidden; re-enabling reminder shows 下一集已就绪 without countdown
  state.playerAutoNext = false;
  elements['cinema-video'].ended = true;
  ctx.handlePlayerEnded();
  assert.strictEqual(state.playerNextTimer, null, 'No countdown timer scheduled on ended');
  assert.strictEqual(elements['player-next-card'].style.display, 'none', 'Ended keeps Next card hidden when reminder is disabled');
  ctx.togglePlayerNextPrompt();
  assert.strictEqual(state.playerNextPromptEnabled, true, 'togglePlayerNextPrompt turns reminder back on');
  assert.strictEqual(localStorage.getItem('velabox_next_prompt'), '1', 'velabox_next_prompt persisted as 1');
  assert.strictEqual(elements['player-next-card'].style.display, 'block', 'Re-enabling reminder at ended shows Next card when auto-next is off');
  assert.strictEqual(elements['player-next-kicker'].textContent, '下一集已就绪', 'Ended with auto-next off shows 下一集已就绪 without countdown');
  elements['cinema-video'].ended = false;
  state.playerAutoNext = true;
  state.playerEndedItemId = '';
  ctx.cancelPlayerNextCountdown();

  // Switching subtitle track resets playerSubOffsetMs to 0
  state.playerSubId = 'sub-a';
  state.playerSubOffsetMs = 500;
  elements['player-sub-select'].value = 'sub-b';
  ctx.applyPlayerSubtitle();
  assert.strictEqual(state.playerSubOffsetMs, 0, 'Switching subtitle track resets playerSubOffsetMs to 0');
  assert.strictEqual(elements['player-sub-offset-val'].textContent, '0 ms', 'Subtitle offset UI resets to 0 ms on track switch');
  assert.strictEqual(localStorage.getItem('velabox_sub_size'), '1.45', 'Subtitle font size persisted to localStorage');

  // Verify teardownCinemaPlayer awaits progress flush before Hub reload
  resolveProgressFlush = null;
  progressResolved = false;
  hubFetchedDuringTeardown = false;
  const closeP = ctx.closeCinemaPlayer();
  await new Promise(r => setImmediate(r));
  assert.strictEqual(hubFetchedDuringTeardown, false, 'Hub must NOT be fetched before progress flush resolves');
  assert(typeof resolveProgressFlush === 'function', 'Progress flush request issued on teardown');
  resolveProgressFlush();
  await closeP;
  await new Promise(r => setImmediate(r));
  assert.strictEqual(hubFetchedDuringTeardown, true, 'Hub fetched after progress flush resolved');
  delete elements['cinema-video'].canPlayType;

  // 32. Dashboard always prefers VelaBox built-in media library stats in KPI Card #2 when d.media.enabled is true
  //     (even if legacy external bridge is also connected), and labels the optional module as 外部兼容桥接.
  resetLogs();
  fetchHandler = async (url) => {
    if (url === '/api/v1/dashboard') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            uptime_sec: 1200,
            modules: { media: true, emby: true },
            emby: { enabled: true, connected: true, library_count: 5, counts: { MovieCount: 99, SeriesCount: 88, EpisodeCount: 777 } },
            media: { enabled: true, stats: { movie_count: 12, series_count: 4, episode_count: 48, video_count: 2, total_bytes: 1073741824 } }
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.loadDashboard();
  assert.strictEqual(elements['stat-emby-title'].textContent, 'VelaBox 媒体库', 'KPI Card #2 title uses VelaBox 媒体库');
  assert.strictEqual(elements['stat-emby'].textContent, '12 影 · 4 剧', 'Built-in media counts take precedence over external bridge when d.media.enabled');
  assert.strictEqual(elements['stat-emby-meta'].textContent, '48 集 · 1.00 GB', 'Built-in media meta shows episodes and formatted bytes');
  assert.strictEqual(elements['dock-emby'].textContent, '内置模式', 'Builtin mode renders 内置模式 in #dock-emby instead of 离线');
  assert(elements['dash-modules'].innerHTML.includes('外部兼容桥接') && !elements['dash-modules'].innerHTML.includes('Emby'), 'Module status grid uses 外部兼容桥接');

  // Fallback to external bridge stats only when !d.media?.enabled
  resetLogs();
  fetchHandler = async (url) => {
    if (url === '/api/v1/dashboard') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            uptime_sec: 1201,
            modules: { media: false, emby: true },
            emby: { enabled: true, connected: true, library_count: 3, counts: { MovieCount: 9, SeriesCount: 2, EpisodeCount: 24 } },
            media: { enabled: false }
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.loadDashboard();
  assert.strictEqual(elements['stat-emby-title'].textContent, 'VelaBox 媒体库', 'External fallback still avoids Emby branding');
  assert.strictEqual(elements['stat-emby'].textContent, '9 影 · 2 剧', 'Falls back to external bridge counts when !d.media.enabled');
  assert.strictEqual(elements['stat-emby-meta'].textContent, '24 集 · 3 个库', 'Falls back to external bridge meta when !d.media.enabled');

  // 33. Empty library onboarding card, disabled notice, and toggleCinemaHeroWatchlist rollback on API error.
  ctx.renderCinemaHub({ stats: { movie_count: 0, series_count: 0, video_count: 0 }, hero: [], continue_watching: [], next_up: [], recently_added: [], top_rated: [], watchlist: [] });
  assert(elements['cinema-hero-wrap'].innerHTML.includes('扫描媒体库') && elements['cinema-hero-wrap'].innerHTML.includes('扫描并刮削 (TMDB)') && elements['cinema-hero-wrap'].innerHTML.includes('配置媒体目录'), 'Empty library renders single welcoming onboarding card with CTAs');
  assert.strictEqual(elements['cinema-recent-section'].style.display, 'none', 'Empty library hides empty recent section');
  assert.strictEqual(elements['cinema-toprated-section'].style.display, 'none', 'Empty library hides empty top-rated section');
  assert.strictEqual(elements['cinema-watchlist-section'].style.display, 'none', 'Empty library hides empty watchlist section');

  ctx.renderCinemaHub({ enabled: false, stats: {} });
  assert(elements['cinema-hero-wrap'].innerHTML.includes('已停用') && elements['cinema-hero-wrap'].innerHTML.includes('openMediaSettings()'), 'Disabled media center shows clear disabled notice');

  resetLogs();
  state.cinemaHeroItems = [{ id: 'mov-fail', item_type: 'movie', title: '测试片', watch_state: { in_watchlist: false } }];
  state.cinemaHeroIdx = 0;
  fetchHandler = async () => ({ ok: false, status: 500, text: async () => JSON.stringify({ code: 500, message: 'db locked' }) });
  await ctx.toggleCinemaHeroWatchlist();
  assert.strictEqual(state.cinemaHeroItems[0].watch_state.in_watchlist, false, 'toggleCinemaHeroWatchlist does NOT optimistically flip on API error');

  // 33b. Cinema Hero auto-rotation timer and shuffleCinemaRecommendations ("换一批").
  resetLogs();
  state.activeTab = 'cinema';
  state.cinemaSub = 'home';
  state.playerActive = false;
  state.cinemaHeroPaused = false;
  ctx.renderCinemaHub({
    enabled: true,
    stats: { movie_count: 2, series_count: 1, episode_count: 10, total_bytes: 1024 },
    hero: [
      { id: 'h-1', item_type: 'series', title: '灵笼', rating: 9.1, backdrop_path: '/b1.jpg' },
      { id: 'h-2', item_type: 'series', title: '剑来', rating: 8.9, backdrop_path: '/b2.jpg' }
    ],
    continue_watching: [],
    next_up: [],
    recently_added: [{ id: 'h-1', item_type: 'series', title: '灵笼', rating: 9.1 }],
    top_rated: [{ id: 'h-2', item_type: 'series', title: '剑来', rating: 8.9 }],
    watchlist: [],
    collections: []
  });
  assert(elements['cinema-hero-wrap'].innerHTML.includes('灵笼'), 'Hero starts at index 0');
  assert(elements['cinema-hero-wrap'].innerHTML.includes('shuffleCinemaRecommendations()'), 'Hero exposes shuffle button');
  assert(state.cinemaHeroTimer !== null && activeTimers.has(state.cinemaHeroTimer), 'Hero schedules 7s auto-rotation timer');
  const heroTimerEntry = activeTimers.get(state.cinemaHeroTimer);
  assert.strictEqual(heroTimerEntry.delay, 7000, 'Hero auto-rotation interval is 7000ms');
  heroTimerEntry.fn();
  assert.strictEqual(state.cinemaHeroIdx, 1, 'Auto-rotation timer advances Hero to next slide');
  assert(elements['cinema-hero-wrap'].innerHTML.includes('剑来'), 'Auto-rotation renders next Hero item');
  ctx.pauseCinemaHeroAutoRotate(true);
  const pausedEntry = activeTimers.get(state.cinemaHeroTimer);
  pausedEntry.fn();
  assert.strictEqual(state.cinemaHeroIdx, 1, 'Hover pause suppresses auto-rotation advance');
  ctx.pauseCinemaHeroAutoRotate(false);

  fetchHandler = async (url) => {
    if (url.startsWith('/api/v1/media/hub?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            enabled: true,
            stats: { movie_count: 2, series_count: 1, episode_count: 10, total_bytes: 1024 },
            hero: [
              { id: 'h-3', item_type: 'movie', title: '星际穿越', rating: 9.3, backdrop_path: '/b3.jpg' },
              { id: 'h-1', item_type: 'series', title: '灵笼', rating: 9.1, backdrop_path: '/b1.jpg' }
            ],
            continue_watching: [], next_up: [], recently_added: [],
            top_rated: [{ id: 'h-3', item_type: 'movie', title: '星际穿越', rating: 9.3 }],
            watchlist: [], collections: []
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.shuffleCinemaRecommendations();
  assert(fetchCalls.some(c => c.url.includes('/api/v1/media/hub?') && c.url.includes('shuffle=1')), 'shuffleCinemaRecommendations requests shuffled hub');
  assert.strictEqual(state.cinemaHeroIdx, 0, 'shuffleCinemaRecommendations resets Hero index to 0');
  assert(elements['cinema-hero-wrap'].innerHTML.includes('星际穿越'), 'shuffleCinemaRecommendations renders new lead Hero');
  ctx.switchTab('dashboard');
  assert.strictEqual(state.cinemaHeroTimer, null, 'Leaving cinema tab clears Hero auto-rotation timer');

  // =========================================================================
  // 4-Area Button & Closed-Loop Audit Regression Suite (Sections 34–37)
  // =========================================================================

  // 34. Area 1: Disk Space Guard global dry_run, confirm prompt details, 409 toast, toggleSidebarFlag on config tab,
  //     quickAction Chinese labels & dry_run, API Key legacy cleanup, openStorageSettings on config, Escape topmost modal.
  resetLogs();
  ctx.renderStorageGuard({
    enabled: false, dry_run: true, trigger_percent: 96, target_percent: 88, warn_percent: 90,
    mounts: [{ mount_point: '/mnt/user', total_bytes: 1000, used_bytes: 970, free_bytes: 30, used_percent: 97.0, status: 'critical' }]
  });
  assert.strictEqual(elements['storage-dryrun-mode-pill'].style.display, 'inline-flex', 'A1-P0-1 dry_run pill visible');
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/storage/cleanup' && opts && opts.method === 'POST') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: { dry_run: true, total_freed_bytes: 1073741824, deleted_count: 0, would_delete_count: 1, skipped_count: 0, items: [{ tier: 2, category: 'brush', title: 'P1', path: '/dl/p1', size_bytes: 1073741824, action: 'would_delete' }] }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  confirmResponses.push(true);
  await ctx.runStorageCleanup(false);
  assert(confirmPrompts.length === 1 && confirmPrompts[0].includes('97.0%') && confirmPrompts[0].includes('88%') && confirmPrompts[0].includes('Tier 2') && confirmPrompts[0].includes('磁盘空间守卫当前未启用') && confirmPrompts[0].includes('全局演练模式'),
    'A1-P0-2 confirm includes usage %, target %, Tiers 2-5, disabled & dry_run notices');
  assert(toasts.some(x => x.cls.includes('warn') && x.text.includes('全局磁盘守卫处于演练模式，未实际删除文件')),
    'A1-P0-1 warns when backend returned dry_run=true for live cleanup click');
  assert(elements['storage-dryrun-box'].innerHTML.includes('前往关闭演练模式') && !elements['storage-dryrun-box'].innerHTML.includes('确认执行清理'),
    'A1-P0-1 renders openStorageSettings button instead of infinite confirm loop');

  // 409 handling on storage cleanup
  resetLogs();
  fetchHandler = async (url) => {
    if (url === '/api/v1/storage/cleanup') return { ok: false, status: 409, text: async () => JSON.stringify({ code: 409, message: 'already running' }) };
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.runStorageCleanup(true);
  assert(toasts.some(x => x.cls.includes('warn') && x.text.includes('磁盘空间清理已在运行中，请稍候')), 'A1-P1-3 409 clean Chinese toast');

  // toggleSidebarFlag while on #tab-config preserves unsaved form/JSON edits and warns on disabled prerequisite
  resetLogs();
  state.activeTab = 'config';
  state.configObj = { server: { host: '0.0.0.0', port: 3000 }, mteam: { enabled: false }, qbittorrent: { enabled: true }, brush: { enabled: false } };
  elements['cfg-srv-host'].value = '127.0.0.1-unsaved';
  elements['cfg-json-text'].value = '{"unsaved":true}';
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/config' && (!opts || !opts.method || opts.method === 'GET')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { server: { host: '0.0.0.0', port: 3000 }, mteam: { enabled: false }, qbittorrent: { enabled: true }, brush: { enabled: false } } }) };
    }
    if (url === '/api/v1/config' && opts && opts.method === 'PUT') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: JSON.parse(opts.body) }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.toggleSidebarFlag('brush');
  assert.strictEqual(elements['cfg-srv-host'].value, '127.0.0.1-unsaved', 'A1-P1-4 toggleSidebarFlag on config tab preserves unsaved form edits');
  assert.strictEqual(elements['cfg-json-text'].value, '{"unsaved":true}', 'A1-P1-4 toggleSidebarFlag on config tab preserves unsaved JSON edits');
  assert.strictEqual(elements['cfg-br-enabled'].checked, true, 'A1-P1-4 updates single brush checkbox in place');
  assert(toasts.some(x => x.cls.includes('warn') && x.text.includes('M-Team')), 'A1-P1-4 warns when prerequisite mteam.enabled is false');

  // openStorageSettings & openUpdateSettings when already on #tab-config skip loadConfig()
  resetLogs();
  state.activeTab = 'config';
  state.cfgPanel = 'server';
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) });
  ctx.openStorageSettings();
  assert.strictEqual(state.cfgPanel, 'storage', 'A1-P1-7 openStorageSettings switches panel directly');
  assert(!fetchCalls.some(c => c.url === '/api/v1/config'), 'A1-P1-7 openStorageSettings on config tab does NOT reload config');

  // quickAction formats emby_refreshed -> 刷新媒体库, dry_run prefix, off-dashboard summary toast
  resetLogs();
  state.activeTab = 'qb';
  fetchHandler = async (url) => {
    if (url === '/api/v1/organizer/sync-qb') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { dry_run: true, organized: 2, skipped: 1, emby_refreshed: true } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.quickAction('/api/v1/organizer/sync-qb', '整理完成', { dry_run: false });
  assert(!elements['dash-action-result'].innerHTML.includes('emby_refreshed'), 'A1-P1-2 no raw emby_refreshed key');
  assert(elements['dash-action-result'].innerHTML.includes('刷新媒体库') && elements['dash-action-result'].innerHTML.includes('[演练模式]'), 'A1-P1-2 Chinese labels & dry_run prefix');
  assert(toasts.some(x => x.text.includes('[演练模式]') && x.text.includes('已入库 2')), 'A1-P1-2 off-dashboard toast includes concise summary');

  // saveApiKeyModal empty removes BOTH velabox_api_key and legacy nastools_api_key
  resetLogs();
  localStorage.setItem('velabox_api_key', 'k1');
  localStorage.setItem('nastools_api_key', 'k2');
  elements['modal-apikey-input'].value = '';
  state.activeTab = 'dashboard';
  ctx.saveApiKeyModal();
  assert.strictEqual(localStorage.getItem('velabox_api_key'), null, 'A1-P1-5 removes velabox_api_key');
  assert.strictEqual(localStorage.getItem('nastools_api_key'), null, 'A1-P1-5 removes legacy nastools_api_key');
  assert(fetchCalls.some(c => c.url === '/healthz'), 'A1-P1-5 calls checkHealth()');
  assert(fetchCalls.some(c => c.url === '/api/v1/dashboard?refresh=1'), 'A1-P1-6 explicit refresh sends ?refresh=1');

  // Escape closes ONLY topmost open modal (cmd-modal above cinema-player-modal)
  resetLogs();
  state.playerActive = false;
  elements['cinema-detail-modal'].classList.add('open');
  elements['cinema-player-modal'].classList.add('open');
  elements['cmd-modal'].classList.add('open');
  (docListeners['keydown'] || []).forEach(fn => fn({ key: 'Escape', preventDefault: () => {} }));
  assert(!elements['cmd-modal'].classList.contains('open'), 'A1-P2 Escape closes topmost cmd-modal');
  assert(elements['cinema-player-modal'].classList.contains('open'), 'A1-P2 Escape leaves player modal underneath open');
  assert(elements['cinema-detail-modal'].classList.contains('open'), 'A1-P2 Escape leaves detail modal underneath open');
  elements['cinema-player-modal'].classList.remove('open');
  elements['cinema-detail-modal'].classList.remove('open');

  // pickPalette Chinese display name
  resetLogs();
  ctx.pickPalette('vela/teal');
  assert(toasts.some(x => x.text.includes('Vela · 海青')), 'A1-P2 pickPalette shows Chinese display name');

  // 35. Area 2: Remux offset/Infinity duration/start_sec subtitles, mov_text+capabilities lazy load,
  //     detail version file_id match, hydrate merge ID + art nonce, capabilities?refresh=1, global scan poll retry+warnings.
  resetLogs();
  state.cinemaCapabilities = null;
  state.playerInfo = null;
  state.playerMode = 'direct';
  state.playerRemuxOffsetSec = 0;
  let remuxProgressBody = null;
  let remuxMarkerBody = null;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/media/capabilities') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { ffmpeg_available: true, hw_accels: ['vaapi'] } }) };
    }
    if (url === '/api/v1/media/capabilities?refresh=1') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { ffmpeg_available: true, hw_accels: ['vaapi'] } }) };
    }
    if (url.startsWith('/api/v1/media/items/ep-rmx/playinfo')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: { id: 'ep-rmx', item_type: 'episode', title: '第1集', season_number: 0, episode_number: 1, runtime_ms: 3600000 },
            selected_file: { id: 'f-rmx', duration_ms: 3600000 },
            files: [{ id: 'f-rmx', version_label: '4K' }],
            subtitles: [{ id: 'sub-mt', format: 'mov_text', language: 'zh', title: '内封MP4', source: 'embedded', is_default: true }],
            markers: [{ item_id: 'ep-rmx', kind: 'intro', start_ms: 100000, end_ms: 180000 }],
            next_episode: { id: 'ep-rmx-2', season_number: 0, episode_number: 2, title: '第2集' },
            watch_state: { position_ms: 120000, duration_ms: 3600000, watched: false },
            direct_play_url: '/api/v1/media/stream/f-rmx?token=t2',
            direct_remux_url: '/api/v1/media/remux/f-rmx.mp4?token=t2',
            stream_token: 't2',
            can_remux: true
          }
        })
      };
    }
    if (url === '/api/v1/media/progress' && opts && opts.method === 'POST') {
      remuxProgressBody = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
    }
    if (url.endsWith('/markers') && opts && opts.method === 'POST') {
      remuxMarkerBody = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.openCinemaPlayer('ep-rmx', '', 'remux');
  assert(fetchCalls.some(c => c.url === '/api/v1/media/capabilities'), 'A2-P1-6 openCinemaPlayer lazily fetched capabilities');
  assert.strictEqual(state.playerSubId, 'sub-mt', 'A2-P1-6 mov_text embedded subtitle enabled once capabilities loaded');
  assert.strictEqual(state.playerRemuxOffsetSec, 120, 'A2-P0-1 playerRemuxOffsetSec set to resumeSec=120');
  assert(state.playerActiveSubUrl.includes('start_sec=120'), 'A2-P0-1 WebVTT subtitle appends start_sec=120 in Remux mode');
  elements['cinema-video'].currentTime = 15;
  elements['cinema-video'].duration = Infinity;
  ctx.handlePlayerTimeUpdate();
  assert.strictEqual(elements['player-next-card'].style.display, 'none', 'A2-P0-1 Infinity duration does not falsely trigger Auto-Next');
  assert.strictEqual(elements['player-skip-btn'].style.display, 'inline-flex', 'A2-P0-1 absolute time 135s triggers intro skip window 100s..180s');
  await ctx.markPlayerIntroEnd();
  assert.strictEqual(remuxMarkerBody && remuxMarkerBody.end_ms, 135000, 'A2-P0-1 markPlayerIntroEnd uses absolute time 135s');
  await ctx.reportPlayerProgress('heartbeat', true);
  assert.strictEqual(remuxProgressBody && remuxProgressBody.position_ms, 135000, 'A2-P0-1 reportPlayerProgress reports absolute 135s');
  assert.strictEqual(remuxProgressBody && remuxProgressBody.duration_ms, 3600000, 'A2-P0-1 reportPlayerProgress falls back to metadata duration instead of Infinity');
  await ctx.closeCinemaPlayer();
  assert.strictEqual(state.playerRemuxOffsetSec, 0, 'A2-P0-1 teardown resets playerRemuxOffsetSec to 0');

  // loadCinemaCapabilities(true) uses ?refresh=1 and toasts
  resetLogs();
  await ctx.loadCinemaCapabilities(true);
  assert(fetchCalls.some(c => c.url === '/api/v1/media/capabilities?refresh=1'), 'A2-P1-1 loadCinemaCapabilities(true) sends ?refresh=1');
  assert(toasts.some(x => x.text.includes('FFmpeg 已就绪')), 'A2-P1-1 loadCinemaCapabilities(true) emits toast');

  // openCinemaDetail matches watch_state.file_id; hydrateCinemaItem uses updated.id & art cache bust
  resetLogs();
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/media/items/m-v/hydrate') && opts && opts.method === 'POST') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { id: 'm-v-merged' } }) };
    }
    if (url.startsWith('/api/v1/media/items/m-v?')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: {
              id: 'm-v', item_type: 'episode', series_id: 'ser-parent', title: '多版本测试',
              watch_state: { file_id: 'f-2' },
              files: [{ id: 'f-1', version_label: '1080p' }, { id: 'f-2', version_label: '4K' }]
            }
          }
        })
      };
    }
    if (url.startsWith('/api/v1/media/items/m-v-merged?')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { item: { id: 'm-v-merged', item_type: 'episode', series_id: 'ser-parent', title: '合并后' } } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: [] }) };
  };
  await ctx.openCinemaDetail('m-v', 'ser-parent');
  assert.strictEqual(state.cinemaDetailVersionIdx, 1, 'A2-P1-7 detail initializes version index from watch_state.file_id');
  await ctx.hydrateCinemaItem('m-v');
  assert.strictEqual(state.cinemaDetail.item.id, 'm-v-merged', 'A2-P1-5 hydrateCinemaItem reloads merged updated.id');
  assert.strictEqual(state.cinemaDetailParentSeriesId, 'ser-parent', 'A2-P1-5 preserves cinemaDetailParentSeriesId');
  assert(ctx.cinemaArtworkUrl('m-v-merged', 'poster', 'w342').includes('v='), 'A2-P1-5 artwork URL includes cache-busting v=');
  ctx.closeModal('cinema-detail-modal');

  // 36. Area 3: 0-episode save confirm, openSubModalFromDetail related_subscriptions + GET fallback,
  //     Douban duplicate guard, sub-search season & button state, history media badge, brush delete active warning.
  resetLogs();
  let subPutBody = null;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/subscriptions/999' && (!opts || !opts.method || opts.method === 'GET')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { id: 999, title: '远端订阅', media_type: 'tv', state: 'active' } }) };
    }
    if (url === '/api/v1/subscriptions/55' && opts && opts.method === 'PUT') {
      subPutBody = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { id: 55, title: '零集测试' } }) };
    }
    if (url === '/api/v1/subscriptions/55/detail') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { subscription: { id: 55, title: '零集测试', media_type: 'tv', season: 1, state: 'active' }, seasons: [{ season: 1, episode_count: 10, subscription_id: 55 }] } }) };
    }
    if (url.startsWith('/api/v1/subscriptions/history?')) {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { items: [{ id: 1, title: '媒体片', media_type: 'movie', status: 'organized', source: 'emby' }], total: 1, page: 1, page_size: 20, total_pages: 1 } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  state.subDetail = {
    subscription: { id: 55, title: '零集测试', media_type: 'tv', season: 1, state: 'active' },
    seasons: [{ season: 1, episode_count: 10, subscription_id: 55 }],
    related_subscriptions: [{ id: 56, title: '关联第2季', media_type: 'tv', season: 2, state: 'active' }]
  };
  state.subDetailSeason = 1;
  state.subDetailTotalEps = 10;
  state.subDetailSelectedEps = {};
  confirmResponses.push(true);
  await ctx.saveDetailSeasonEpisodes();
  assert(confirmPrompts.some(p => p.includes('未勾选任何缺失集数')), 'A3-P1-1 confirms before saving 0 missing episodes');
  assert(subPutBody && Array.isArray(subPutBody.missing_episodes) && subPutBody.missing_episodes.length === 0, 'A3-P1-1 sends explicit missing_episodes: []');

  // openSubModalFromDetail preserves related_subscriptions before closing modal
  state.subDetail = {
    subscription: { id: 55, title: '主订阅', media_type: 'tv', season: 1, state: 'active' },
    related_subscriptions: [{ id: 56, title: '关联第2季', media_type: 'tv', season: 2, state: 'active' }]
  };
  ctx.openSubModalFromDetail(56);
  assert.strictEqual(elements['sub-title'].value, '关联第2季', 'A3-P1-2 captures related_subscriptions before closeModal clears subDetail');
  ctx.closeModal('sub-add-modal');

  // openSubModal async GET fallback
  ctx.openSubModal(999);
  await new Promise(r => setImmediate(r));
  assert.strictEqual(elements['sub-title'].value, '远端订阅', 'A3-P1-2 async GET /api/v1/subscriptions/{id} fallback populates form');
  ctx.closeModal('sub-add-modal');

  // Douban duplicate guard
  state.subscriptions = [{ id: 77, title: '沙丘', douban_id: '3001114', state: 'active' }];
  state.doubanItems = [{ title: '沙丘', year: '2021', media_type: 'movie', douban_id: '3001114', rating: 8.0 }];
  ctx.renderDoubanResults();
  assert(elements['db-results-wall'].innerHTML.includes('已订阅') && elements['db-results-wall'].innerHTML.includes('openSubDetailModal(77)'), 'A3-P1-4 Douban card shows 已订阅 and opens existing detail');

  // History source badge maps emby -> 媒体库
  await ctx.loadSubHistory(false);
  assert(elements['sub-hist-body'].innerHTML.includes('媒体库') && !elements['sub-hist-body'].innerHTML.includes('>emby<'), 'A3-P1-8 history maps source emby to 媒体库');

  // deleteBrushTask active torrents warning
  resetLogs();
  state.brushStats = { tasks: [{ task_id: 9, active_count: 3 }] };
  confirmResponses.push(false);
  await ctx.deleteBrushTask(9);
  assert(confirmPrompts.some(p => p.includes('3 个活跃刷流种子') && p.includes('1B/s')), 'A3-P1-9 deleteBrushTask warns about active torrents');

  // jumpSubPane('history', 'downloading') pre-sets #sub-hist-status
  ctx.jumpSubPane('history', 'downloading');
  assert.strictEqual(elements['sub-hist-status'].value, 'downloading', 'A3-P2-4 jumpSubPane pre-sets #sub-hist-status');

  // 37. Area 4: Auto-Update checking+apply_running polling, web_self_update_blocked_reason guard, cancel canceled=false,
  //     pollServerBackOnline old-version timeout, supplementModalSeries season, filtered batch scope, testMTeamFromConfig, saveConfig restart hint.
  resetLogs();
  ctx.renderUpdateStatus({
    current_version: 'v1.2.0', platform: 'linux-amd64', running_in_docker: false, can_self_update: true,
    web_self_update_blocked_reason: '请先配置 server.api_key',
    status: 'available', update_available: true,
    latest: { version: '1.3.0', release_notes: { zh: '更新' } }, progress: {}
  });
  assert(elements['upd-release-box'].innerHTML.includes('需先配置 API Key') && elements['upd-release-box'].innerHTML.includes("switchCfgPanel('server')"),
    'A4-P1-6 web_self_update_blocked_reason disables apply and renders 去设置 API Key');

  ctx.renderUpdateStatus({
    current_version: 'v1.2.0', platform: 'linux-amd64', running_in_docker: false, can_self_update: true,
    status: 'checking', apply_running: true, latest: { version: '1.3.0' }, progress: { percent: 0 }
  });
  assert(elements['upd-release-box'].innerHTML.includes('cancelSystemUpdate()'), 'A4-P0-1 checking + apply_running renders Cancel button');

  // cancelSystemUpdate handles canceled=false
  resetLogs();
  fetchHandler = async (url) => {
    if (url === '/api/v1/system/update/cancel') return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { status: 'verifying', canceled: false } }) };
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.cancelSystemUpdate();
  assert(toasts.some(x => x.cls.includes('warn') && x.text.includes('更新已进入替换阶段，无法取消')), 'A4-P2 cancelSystemUpdate warns when canceled=false');
  ctx.stopUpdatePoll();

  // pollServerBackOnline does NOT succeed at attempt 10 when version still mismatches
  resetLogs();
  activeTimers.clear();
  let healthCalls = 0;
  fetchHandler = async () => {
    healthCalls++;
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { status: 'ok', version: 'v1.2.0' } }) };
  };
  ctx.pollServerBackOnline('1.3.0');
  for (let i = 0; i < 45 && state.updateReconnectTimer; i++) {
    const id = state.updateReconnectTimer;
    const entry = activeTimers.get(id);
    activeTimers.delete(id);
    await entry.fn();
  }
  assert(healthCalls >= 40, 'A4-P1-10 pollServerBackOnline does not exit early at attempt 10 on old version');
  assert.strictEqual(state.updateReconnectTimedOut, true, 'A4-P1-10 marks timeout when old version persists');
  assert(toasts.some(x => x.cls.includes('warn') && x.text.includes('v1.2.0')), 'A4-P1-10 warns explicitly about old version on timeout');

  // supplementModalSeries passes selected #audit-mt-season before closing modal
  resetLogs();
  let suppModalBody = null;
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/emby/analysis/supplement') {
      suppModalBody = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { status: 'subscribed', message: 'ok' } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  state.embyAuditReport = {
    id: 'rep-s', summary: {},
    missing_series: [{ emby_item_id: 'ms-s', title: '多季剧', media_type: 'tv', seasons: [{ season: 1, missing_episodes: [1] }, { season: 3, missing_episodes: [2] }] }],
    education_groups: []
  };
  state.auditModalSeriesId = 'ms-s';
  elements['audit-mt-season'].value = '3';
  await ctx.supplementModalSeries('subscribe_only');
  assert.strictEqual(suppModalBody && suppModalBody.season, 3, 'A4-P1-7 supplementModalSeries reads #audit-mt-season=3 before closing modal');

  // testMTeamFromConfig sends unsaved form inputs via POST
  resetLogs();
  let mtCfgBody = null;
  elements['cfg-mt-domain'].value = 'api.m-team.test';
  elements['cfg-mt-apikey'].value = 'unsaved-key';
  elements['cfg-mt-proxy'].value = 'http://127.0.0.1:7890';
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/mteam/test' && opts && opts.method === 'POST') {
      mtCfgBody = JSON.parse(opts.body);
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: { ok: true, detail: 'connected' } }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.testMTeamFromConfig();
  assert.deepStrictEqual(mtCfgBody, { domain: 'api.m-team.test', api_key: 'unsaved-key', proxy: 'http://127.0.0.1:7890' }, 'A4-P2-1 testMTeamFromConfig POSTs unsaved form fields');

  // saveConfig restart hint when port changes
  resetLogs();
  state.cfgPanel = 'server';
  state.configObj = { server: { host: '0.0.0.0', port: 3000, api_key: '', log_level: 'info', data_dir: '/data', tz: 'Asia/Shanghai' } };
  ctx.fillConfigForm(state.configObj);
  elements['cfg-srv-port'].value = '8080';
  fetchHandler = async (url, opts) => {
    if (url === '/api/v1/config' && opts && opts.method === 'PUT') {
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: JSON.parse(opts.body) }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  await ctx.saveConfig();
  assert(toasts.some(x => x.text.includes('部分基础服务参数需重启后生效')), 'A4-P2-2 saveConfig appends restart hint on port change');

  // 34. Auto-next episode prefetch, remux preservation, spurious-pause suppression, AbortError/NotAllowedError recovery & VelaPlay import/routing.
  resetLogs();
  state.cinemaCapabilities = { ffmpeg_available: true, webdav_enabled: true, webdav_path: '/webdav/', webdav_username: 'family' };
  state.playerNextInfoCache = {};
  state.playerAutoNext = true;
  const autoNextProgressEvents = [];
  let ep2PlayCalls = 0;
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/media/items/ep-a1/playinfo')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: { id: 'ep-a1', item_type: 'episode', title: '第72集', series_title: '测试短剧', season_number: 8, episode_number: 72, runtime_ms: 105000 },
            selected_file: { id: 'f-a1', duration_ms: 105000 },
            files: [{ id: 'f-a1', version_label: '1080p' }],
            subtitles: [],
            next_episode: { id: 'ep-a2', season_number: 8, episode_number: 73, title: '第73集' },
            direct_play_url: '/api/v1/media/stream/f-a1?token=ta1',
            direct_remux_url: '/api/v1/media/remux/f-a1.mp4?token=ta1',
            stream_token: 'ta1',
            browser_direct_hint: 'direct',
            can_remux: true,
            external_players: [{ id: 'velaplay', name: 'VelaPlay', url: 'velaplay://x-callback-url/play?url=x' }]
          }
        })
      };
    }
    if (url.startsWith('/api/v1/media/items/ep-a2/playinfo')) {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: { id: 'ep-a2', item_type: 'episode', title: '第73集', series_title: '测试短剧', season_number: 8, episode_number: 73, runtime_ms: 72000 },
            selected_file: { id: 'f-a2', duration_ms: 72000 },
            files: [{ id: 'f-a2', version_label: '1080p' }],
            subtitles: [],
            next_episode: null,
            direct_play_url: '/api/v1/media/stream/f-a2?token=ta2',
            direct_remux_url: '/api/v1/media/remux/f-a2.mp4?token=ta2',
            stream_token: 'ta2',
            browser_direct_hint: 'direct',
            can_remux: true,
            external_players: [{ id: 'velaplay', name: 'VelaPlay', url: 'velaplay://x-callback-url/play?url=y' }]
          }
        })
      };
    }
    if (url === '/api/v1/media/progress' && opts && opts.method === 'POST') {
      autoNextProgressEvents.push(JSON.parse(opts.body));
      return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };
  elements['cinema-video'].canPlayType = () => '';
  elements['cinema-video'].play = () => {
    ep2PlayCalls++;
    if (state.playerInfo && state.playerInfo.item && state.playerInfo.item.id === 'ep-a2' && ep2PlayCalls === 2) {
      const e = new Error('load interrupted');
      e.name = 'AbortError';
      return Promise.reject(e);
    }
    return Promise.resolve();
  };
  await ctx.openCinemaPlayer('ep-a1', '', 'remux');
  // Flush microtask chain for background prefetchNextCinemaPlayInfo (fetch -> text -> json -> cache)
  for (let i = 0; i < 8; i++) await Promise.resolve();
  assert(state.playerNextInfoCache['default:ep-a2'], 'openCinemaPlayer prefetches next_episode playinfo');
  assert.strictEqual(elements['player-next-btn'].style.display, 'inline-flex', 'HUD next-episode button shown when next_episode exists');

  // Short drama (105s) must NOT show next card 30s early (at 75s), only in final ~12s
  elements['cinema-video'].currentTime = 75;
  elements['cinema-video'].duration = 105;
  ctx.handlePlayerTimeUpdate();
  assert.strictEqual(elements['player-next-card'].style.display, 'none', 'Short drama does not show next card 30s early');
  elements['cinema-video'].currentTime = 96;
  ctx.handlePlayerTimeUpdate();
  assert.strictEqual(elements['player-next-card'].style.display, 'block', 'Short drama shows next card in final 12s');

  // Disabling next-episode reminder hides card in preview window, yet auto-next STILL immediately advances on ended
  // even in normal windowed mode (not native fullscreen) with no countdown timer.
  ctx.disablePlayerNextPrompt();
  assert.strictEqual(elements['player-next-card'].style.display, 'none', 'Disabling reminder hides short-drama next card');
  ctx.handlePlayerTimeUpdate();
  assert.strictEqual(elements['player-next-card'].style.display, 'none', 'Subsequent timeupdate keeps next card hidden when reminder is disabled');
  elements['cinema-video'].webkitDisplayingFullscreen = false;
  elements['cinema-video'].paused = true;
  elements['cinema-video'].ended = false;
  ctx.handlePlayerEnded();
  assert.strictEqual(state.playerNextTimer, null, 'Auto-next advances immediately without scheduling countdown timer');
  assert.strictEqual(state.playerInfo && state.playerInfo.item && state.playerInfo.item.id, 'ep-a2', 'Auto-next synchronously switches to prefetched ep-a2 even in windowed mode & with reminder disabled');
  assert.strictEqual(state.playerMode, 'remux', 'Auto-next preserves remux mode across episodes');
  assert.strictEqual(elements['cinema-video'].autoplay, true, 'Auto-next enables video.autoplay = true');
  // Wait microtask for AbortError rejection handler, then fire canplay to verify automatic retry
  await Promise.resolve();
  await Promise.resolve();
  assert.strictEqual(state.playerWantPlay, true, 'AbortError keeps playerWantPlay=true for canplay retry');
  const callsBeforeCanPlay = ep2PlayCalls;
  ctx.handlePlayerCanPlay();
  assert.strictEqual(ep2PlayCalls, callsBeforeCanPlay + 1, 'canplay retries video.play() after AbortError');
  // Spurious pause during switch must not record position_ms=0 for ep-a2
  assert(!autoNextProgressEvents.some(e => e.item_id === 'ep-a2' && e.event === 'pause'), 'Spurious pause during episode swap is suppressed');

  // Re-enable reminder and verify restorePlayerNextPromptPref reads localStorage accurately
  ctx.togglePlayerNextPrompt();
  assert.strictEqual(state.playerNextPromptEnabled, true, 'togglePlayerNextPrompt restores reminder enabled');
  localStorage.setItem('velabox_next_prompt', '0');
  ctx.restorePlayerNextPromptPref();
  assert.strictEqual(state.playerNextPromptEnabled, false, 'restorePlayerNextPromptPref restores disabled state from localStorage');
  localStorage.removeItem('velabox_next_prompt');
  ctx.restorePlayerNextPromptPref();
  assert.strictEqual(state.playerNextPromptEnabled, true, 'restorePlayerNextPromptPref defaults to shown when unset');

  // Closing player while an async openCinemaPlayer fetch is in flight invalidates the late response
  let resolveLatePlayInfo = null;
  const origFetchHandler = fetchHandler;
  fetchHandler = async (url, opts) => {
    if (url.startsWith('/api/v1/media/items/ep-late/playinfo')) {
      await new Promise(r => { resolveLatePlayInfo = r; });
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: { id: 'ep-late', item_type: 'episode', title: '晚到集', season_number: 1, episode_number: 9, runtime_ms: 60000 },
            selected_file: { id: 'f-late', duration_ms: 60000 },
            files: [{ id: 'f-late', version_label: '1080p' }],
            subtitles: [],
            direct_play_url: '/api/v1/media/stream/f-late?token=tlate'
          }
        })
      };
    }
    return origFetchHandler(url, opts);
  };
  const lateOpenP = ctx.openCinemaPlayer('ep-late');
  await new Promise(r => setImmediate(r));
  await ctx.closeCinemaPlayer();
  assert(!elements['cinema-player-modal'].classList.contains('open'), 'Player modal closed while ep-late fetch is in flight');
  assert(typeof resolveLatePlayInfo === 'function', 'ep-late playinfo fetch was issued');
  resolveLatePlayInfo();
  await lateOpenP;
  assert.strictEqual(state.playerActive, false, 'Late openCinemaPlayer response does not reactivate closed player');
  assert(!elements['cinema-player-modal'].classList.contains('open'), 'Late openCinemaPlayer response does not reopen closed modal');
  fetchHandler = origFetchHandler;
  await ctx.openCinemaPlayer('ep-a2');

  // NotAllowedError shows clickable autoplay resume overlay button instead of failing silently
  elements['cinema-video'].play = () => {
    const e = new Error('autoplay blocked');
    e.name = 'NotAllowedError';
    return Promise.reject(e);
  };
  ctx.attemptCinemaVideoPlay(elements['cinema-video'], false);
  await Promise.resolve();
  await Promise.resolve();
  assert.strictEqual(elements['player-autoplay-resume-btn'].style.display, 'inline-flex', 'NotAllowedError shows clickable continue-playing overlay');
  elements['cinema-video'].play = () => Promise.resolve();
  ctx.resumeCinemaVideoFromPrompt();
  assert.strictEqual(elements['player-autoplay-resume-btn'].style.display, 'none', 'Clicking resume overlay hides prompt');

  // Toggle auto-next persists to localStorage
  ctx.togglePlayerAutoNext();
  assert.strictEqual(state.playerAutoNext, false, 'togglePlayerAutoNext turns off auto-next');
  assert.strictEqual(localStorage.getItem('velabox_auto_next'), '0', 'velabox_auto_next persisted as 0');
  ctx.togglePlayerAutoNext();
  assert.strictEqual(state.playerAutoNext, true, 'togglePlayerAutoNext turns auto-next back on');

  // VelaPlay one-click import URL builder (native VelaBox media server)
  elements['cinema-webdav-url'].value = 'http://192.168.1.2:3000/webdav/';
  const vpImport = ctx.buildVelaPlayImportServerURL();
  assert(vpImport.startsWith('velaplay://importserver?type=velabox&name=VelaBox&address='), 'buildVelaPlayImportServerURL builds native velabox importserver link');
  assert(vpImport.includes('velabox='), 'VelaPlay import URL carries velabox companion base URL');

  await ctx.closeCinemaPlayer();

  // 35. Cinema artwork card thumbnail hooks, fallback toggle & cached client-side frame fallback.
  state.cinemaClientThumbs = {};
  const wideHtml = ctx.renderCinemaWideCard({
    id: 'ep-thumb-1',
    item_type: 'episode',
    series_title: '持械入宋',
    title: '第 1 集',
    season_number: 1,
    episode_number: 1,
    resolution: '1080p',
    runtime_ms: 135000,
    watch_state: { file_id: 'mf-thumb-1', position_ms: 9000, duration_ms: 135000 }
  }, 'continue');
  assert(wideHtml.includes('data-file-id="mf-thumb-1"'), 'renderCinemaWideCard carries data-file-id for client fallback');
  assert(wideHtml.includes('onload="handleCinemaImgLoad(this)"') && wideHtml.includes('onerror="handleCinemaImgError(this)"'), 'renderCinemaWideCard wires load/error thumbnail handlers');
  const fakeFb = { style: { display: '' }, classList: { contains: c => c === 'vc-poster-fallback' } };
  const fakeImg = { style: { display: '' }, dataset: { fileId: 'mf-thumb-1' }, src: '/api/v1/media/artwork/ep-thumb-1/still', previousElementSibling: fakeFb, isConnected: true };
  ctx.handleCinemaImgLoad(fakeImg);
  assert.strictEqual(fakeFb.style.display, 'none', 'handleCinemaImgLoad hides fallback text sibling once image loads');
  state.cinemaClientThumbs['mf-thumb-1'] = 'data:image/jpeg;base64,/9j/4AAQ';
  ctx.handleCinemaImgError(fakeImg);
  assert.strictEqual(fakeImg.src, 'data:image/jpeg;base64,/9j/4AAQ', 'handleCinemaImgError applies cached client thumbnail on 404');
  assert.strictEqual(fakeImg.dataset.clientThumb, '1', 'handleCinemaImgError marks clientThumb=1 to prevent error loops');
  assert.strictEqual(fakeFb.style.display, 'none', 'cached client thumbnail hides fallback text');

  // 36. Interactive Spotlight Walkthrough Tour (geometry, SVG paths, stepping, shortcuts, auth-wall safety).
  const guideSteps = vm.runInContext('OPERATION_GUIDE_STEPS', ctx);
  assert.strictEqual(guideSteps.length, 9, 'OPERATION_GUIDE_STEPS has 9 curated steps');

  // Overlap deduplication: shallow vertical trim, shallow horizontal trim, deep overlap union.
  const vTrimmed = ctx.deduplicateGuideOverlaps([
    { id: 'a', x: 20, y: 20, width: 200, height: 60, cornerRadius: 12 },
    { id: 'b', x: 20, y: 74, width: 200, height: 60, cornerRadius: 12 }
  ]);
  assert.strictEqual(vTrimmed.length, 2, 'shallow vertical overlap keeps 2 separate cutouts');
  assert(vTrimmed[0].y + vTrimmed[0].height < vTrimmed[1].y, 'shallow vertical overlap cleanly separated with gap');

  const hTrimmed = ctx.deduplicateGuideOverlaps([
    { id: 'a', x: 20, y: 20, width: 100, height: 80, cornerRadius: 12 },
    { id: 'b', x: 112, y: 20, width: 100, height: 80, cornerRadius: 12 }
  ]);
  assert.strictEqual(hTrimmed.length, 2, 'shallow horizontal overlap keeps 2 separate cutouts');
  assert(hTrimmed[0].x + hTrimmed[0].width < hTrimmed[1].x, 'shallow horizontal overlap cleanly separated');

  const deepMerged = ctx.deduplicateGuideOverlaps([
    { id: 'a', x: 20, y: 20, width: 140, height: 100, cornerRadius: 12 },
    { id: 'b', x: 60, y: 50, width: 140, height: 100, cornerRadius: 12 }
  ]);
  assert.strictEqual(deepMerged.length, 1, 'deep overlap merges into single union cutout to prevent even-odd inversion');
  assert.strictEqual(deepMerged[0].x, 20, 'union cutout preserves minX');
  assert.strictEqual(deepMerged[0].width, 180, 'union cutout covers combined width');

  // Multi-spotlight resolution + fallback targets when primary targets unmounted.
  const mteamStep = guideSteps.find(s => s.id === 'mteam-brush');
  const resolvedPrimary = ctx.resolveGuideSpotlights(mteamStep, {
    'mteam.actions': { x: 860, y: 88, width: 320, height: 34 },
    'mteam.subtabs': { x: 290, y: 148, width: 380, height: 34 }
  }, 1280, 800);
  assert.strictEqual(resolvedPrimary.length, 2, 'resolveGuideSpotlights resolves both simultaneous spotlights');
  const resolvedFallback = ctx.resolveGuideSpotlights(mteamStep, {
    'mteam.heading': { x: 290, y: 84, width: 220, height: 38 }
  }, 1280, 800);
  assert.strictEqual(resolvedFallback.length, 1, 'resolveGuideSpotlights falls back when primary targets unmounted');
  assert.strictEqual(resolvedFallback[0].id, 'mteam.heading', 'fallback target id matched');

  // Card layout solver: below multi-spotlight with upward beak, trailing next to sidebar, centered fallback.
  const belowLayout = ctx.solveGuideCardLayout({
    viewportW: 1280, viewportH: 800,
    spotlights: resolvedPrimary,
    preferredEdge: 'bottom', preferredAlignment: 'trailing',
    cardWidth: 384, cardHeight: 240
  });
  assert.strictEqual(belowLayout.arrowEdge, 'top', 'card placed below spotlight points beak upward');
  assert(belowLayout.cardFrame.y >= resolvedPrimary[1].y + resolvedPrimary[1].height + 16 - 0.5, 'card does not collide with spotlights');

  const sidebarLayout = ctx.solveGuideCardLayout({
    viewportW: 1280, viewportH: 800,
    spotlights: [{ id: 'sidebar.nav', x: 14, y: 170, width: 228, height: 420, cornerRadius: 12 }],
    preferredEdge: 'trailing', preferredAlignment: 'leading',
    cardWidth: 384, cardHeight: 240
  });
  assert.strictEqual(sidebarLayout.arrowEdge, 'leading', 'card placed right of sidebar points beak left');
  assert(sidebarLayout.cardFrame.x >= 258, 'card sits cleanly to right of sidebar');

  const centerLayout = ctx.solveGuideCardLayout({
    viewportW: 1280, viewportH: 800,
    spotlights: [],
    preferredEdge: 'bottom', preferredAlignment: 'center',
    cardWidth: 384, cardHeight: 240
  });
  assert.strictEqual(centerLayout.arrowEdge, null, 'centered fallback omits directional beak');
  assert(Math.abs(centerLayout.cardFrame.x - (1280 - 384) / 2) < 1, 'centered fallback horizontally centered');

  // Pure SVG even-odd scrim path + seamless integrated bubble beak paths.
  const scrimD = ctx.buildGuideScrimPath(1280, 800, resolvedPrimary);
  assert(scrimD.startsWith('M 0 0 H 1280 V 800 H 0 Z '), 'scrim path starts with full viewport outer rect');
  assert(scrimD.includes(' A '), 'scrim path emits rounded cutout arcs');
  for (const edge of ['top', 'bottom', 'leading', 'trailing']) {
    const bubbleD = ctx.buildGuideBubblePath(384, 240, 16, edge, 160, 18, 9);
    assert(bubbleD.includes(' Q ') && bubbleD.endsWith(' Z'), 'bubble path with ' + edge + ' beak includes rounded quadratic tip');
  }
  const plainBubbleD = ctx.buildGuideBubblePath(384, 240, 16, null, 0, 18, 9);
  assert(!plainBubbleD.includes(' Q ') && plainBubbleD.endsWith(' Z'), 'bubble path without beak has no beak tip');

  // Tour open, tab auto-switch, keyboard navigation (ArrowRight/ArrowLeft/Escape), and localStorage persistence.
  resetLogs();
  localStorage.removeItem('velabox_guide_dismissed');
  state.authPrompted = false;
  state.playerActive = false;
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) });
  ctx.openOperationGuide(0);
  assert.strictEqual(state.guideOpen, true, 'openOperationGuide opens tour');
  assert(elements['velabox-guide-overlay'].classList.contains('open'), 'guide overlay has .open class');
  assert.strictEqual(elements['vg-counter'].textContent, '1 / 9', 'step 1 counter shown');
  assert.strictEqual(elements['vg-prev-btn'].style.display, 'none', 'prev button hidden on step 1');
  assert.strictEqual(elements['vg-next-btn'].textContent, '下一步', 'next button label on step 1');
  assert(elements['vg-scrim-path'].getAttribute('d').startsWith('M 0 0 H '), 'scrim path updated on open');
  assert(elements['vg-bubble-path'].getAttribute('d').endsWith(' Z'), 'bubble path updated on open');

  // ArrowRight advances step; stepping to step 3 auto-switches tab to mteam.
  const fireKey = (key) => {
    let prevented = false;
    (docListeners.keydown || []).forEach(fn => fn({ key, preventDefault: () => { prevented = true; } }));
    return prevented;
  };
  assert.strictEqual(fireKey('ArrowRight'), true, 'ArrowRight handled while guide open');
  assert.strictEqual(state.guideStepIndex, 1, 'ArrowRight advances to step 2');
  assert.strictEqual(elements['vg-prev-btn'].style.display, '', 'prev button visible on step 2');
  fireKey('ArrowRight');
  assert.strictEqual(state.guideStepIndex, 2, 'ArrowRight advances to step 3');
  assert.strictEqual(state.activeTab, 'mteam', 'step 3 auto-switches activeTab to mteam');
  fireKey('ArrowLeft');
  assert.strictEqual(state.guideStepIndex, 1, 'ArrowLeft steps back to step 2');
  assert.strictEqual(state.activeTab, 'dashboard', 'stepping back auto-switches tab back to dashboard');

  // Jump to last step -> shows 完成 and clicking next dismisses + persists localStorage.
  ctx.selectOperationGuideStep(guideSteps.length - 1);
  assert.strictEqual(state.activeTab, 'config', 'last step auto-switches to config');
  assert.strictEqual(elements['vg-next-btn'].textContent, '完成', 'last step shows 完成 button');
  ctx.nextOperationGuideStep();
  assert.strictEqual(state.guideOpen, false, 'clicking 完成 closes tour');
  assert.strictEqual(localStorage.getItem('velabox_guide_dismissed'), '1', '完成 persists velabox_guide_dismissed=1');

  // Escape dismisses open tour and persists flag.
  localStorage.removeItem('velabox_guide_dismissed');
  ctx.openOperationGuide('cinema-hub');
  assert.strictEqual(state.activeTab, 'cinema', 'openOperationGuide by step id switches to cinema');
  assert.strictEqual(fireKey('Escape'), true, 'Escape handled while guide open');
  assert.strictEqual(state.guideOpen, false, 'Escape closes tour');
  assert.strictEqual(localStorage.getItem('velabox_guide_dismissed'), '1', 'Escape persists velabox_guide_dismissed=1');

  // Auth-wall safety: 401 closes open tour WITHOUT setting dismissed, and first-launch auto-guide never schedules on 401 / open apikey-modal.
  localStorage.removeItem('velabox_guide_dismissed');
  state.guideAutoChecked = false;
  state.guideAuthVerified = false;
  state.guideDeepLinked = false;
  state.authPrompted = false;
  ctx.openOperationGuide(0);
  await new Promise(r => setImmediate(r));
  state.guideAutoChecked = false;
  state.guideAuthVerified = false;
  fetchHandler = async () => ({ ok: false, status: 401, text: async () => JSON.stringify({ code: 401, message: 'unauthorized' }) });
  let got401 = false;
  try { await ctx.api('/api/v1/dashboard'); } catch (e) { got401 = Boolean(e && e.isAuthError); }
  await new Promise(r => setImmediate(r));
  assert.strictEqual(got401, true, '401 throws auth error');
  assert.strictEqual(state.guideOpen, false, '401 closes open tour immediately so it never overlays apikey-modal');
  assert.strictEqual(localStorage.getItem('velabox_guide_dismissed'), null, '401 close does NOT mark tour dismissed');
  assert.strictEqual(state.guideAutoChecked, false, 'first-launch guide did not schedule on 401');

  // Once auth succeeds and apikey-modal is closed, first-launch guide schedules cleanly.
  ctx.closeModal('apikey-modal');
  state.authPrompted = false;
  activeTimers.clear();
  fetchHandler = async () => ({ ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) });
  await ctx.api('/api/v1/dashboard');
  assert.strictEqual(state.guideAuthVerified, true, 'authenticated /api/v1/* marks guideAuthVerified');
  assert.strictEqual(state.guideAutoChecked, true, 'first-launch guide scheduled after auth verified');
  assert(state.guideAutoTimer !== null, 'first-launch guide timer registered');
  const autoEntry = activeTimers.get(state.guideAutoTimer);
  assert(autoEntry && typeof autoEntry.fn === 'function', 'first-launch timer callback present');
  autoEntry.fn();
  assert.strictEqual(state.guideOpen, true, 'first-launch timer opens tour once authenticated');
  ctx.dismissOperationGuide();

  // VelaCinema media deletion UI: detail buttons, version/episode/season deletion, 423 force retry, and player teardown.
  resetLogs();
  state.activeTab = 'cinema';
  state.cinemaSub = 'home';
  state.apiKey = 'test-secret-key';
  state.cinemaCapabilities = { can_delete_media: true, ffmpeg_available: true };
  state.cinemaHeroItems = [
    { id: 'mov-1', title: '星际穿越', item_type: 'movie' },
    { id: 'mov-keep', title: '盗梦空间', item_type: 'movie' }
  ];
  state.cinemaLibraryItems = [
    { id: 'mov-1', title: '星际穿越', item_type: 'movie' },
    { id: 'mov-keep', title: '盗梦空间', item_type: 'movie' }
  ];
  state.cinemaHub = {
    recently_added: [{ id: 'mov-1', title: '星际穿越', item_type: 'movie' }],
    top_rated: [],
    watchlist: [],
    continue_watching: [],
    next_up: []
  };
  state.cinemaDetail = {
    item: {
      id: 'mov-1',
      title: '星际穿越',
      item_type: 'movie',
      watch_state: { keep_forever: true },
      files: [
        { id: 'file-4k', version_label: '4K Remux', size: 42949672960, path: '/media/movies/Interstellar/Interstellar.4K.mkv' },
        { id: 'file-1080p', version_label: '1080p', size: 10737418240, path: '/media/movies/Interstellar/Interstellar.1080p.mkv' }
      ]
    },
    seasons: [],
    episodes: [],
    external_players: [],
    related: []
  };
  state.cinemaDetailVersionIdx = 0;
  ctx.openModal('cinema-detail-modal');
  ctx.renderCinemaDetail();
  assert(elements['cinema-detail-body'].innerHTML.includes('删除影片'), 'movie detail renders 删除影片 button');
  assert(elements['cinema-detail-body'].innerHTML.includes('删除此版本'), 'multi-version movie detail renders 删除此版本 button');

  // When can_delete_media is explicitly false, delete buttons are hidden.
  state.cinemaCapabilities = { can_delete_media: false };
  ctx.renderCinemaDetail();
  assert(!elements['cinema-detail-body'].innerHTML.includes('删除影片'), 'can_delete_media=false hides 删除影片 button');
  assert(!elements['cinema-detail-body'].innerHTML.includes('删除此版本'), 'can_delete_media=false hides 删除此版本 button');
  state.cinemaCapabilities = { can_delete_media: true };
  ctx.renderCinemaDetail();

  // Multi-version file delete sends DELETE /api/v1/media/files/{fileID} with X-API-Key header and reloads detail when item remains.
  let deleteCalls = [];
  let detailReloads = 0;
  fetchHandler = async (url, opts) => {
    const method = (opts && opts.method) || 'GET';
    if (method === 'DELETE') {
      deleteCalls.push({ url, headers: (opts && opts.headers) || {} });
      if (url.includes('/api/v1/media/files/file-4k')) {
        return {
          ok: true,
          status: 200,
          text: async () => JSON.stringify({
            code: 0,
            data: { deleted: true, item_id: 'mov-1', file_id: 'file-4k', removed_item_ids: [], reclaimed_bytes: 42949672960 }
          })
        };
      }
      if (url.includes('/api/v1/media/items/mov-1') && url.includes('force=false')) {
        return {
          ok: false,
          status: 423,
          text: async () => JSON.stringify({ code: 423, message: '该媒体已开启「永不清理」保护锁定' })
        };
      }
      if (url.includes('/api/v1/media/items/mov-1') && url.includes('force=true')) {
        return {
          ok: true,
          status: 200,
          text: async () => JSON.stringify({
            code: 0,
            data: { deleted: true, item_id: 'mov-1', removed_item_ids: ['mov-1'], reclaimed_bytes: 10737418240 }
          })
        };
      }
    }
    if (url.includes('/api/v1/media/items/mov-1?')) {
      detailReloads++;
      return {
        ok: true,
        status: 200,
        text: async () => JSON.stringify({
          code: 0,
          data: {
            item: {
              id: 'mov-1',
              title: '星际穿越',
              item_type: 'movie',
              watch_state: { keep_forever: true },
              files: [{ id: 'file-1080p', version_label: '1080p', size: 10737418240, path: '/media/movies/Interstellar/Interstellar.1080p.mkv' }]
            },
            seasons: [],
            episodes: [],
            external_players: [],
            related: []
          }
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ code: 0, data: {} }) };
  };

  ctx.openCinemaDeleteModal({ kind: 'file', itemId: 'mov-1', fileId: 'file-4k' });
  assert(elements['cinema-delete-modal'].classList.contains('open'), 'openCinemaDeleteModal opens confirmation modal');
  assert.strictEqual(elements['cinema-delete-files-chk'].checked, true, 'delete_files defaults to checked');
  assert.strictEqual(elements['cinema-delete-force-wrap'].style.display, '', 'locked item reveals force checkbox upfront');
  await ctx.confirmCinemaDelete();
  await new Promise(r => setImmediate(r));
  assert.strictEqual(deleteCalls.length, 1, 'version delete issued 1 DELETE call');
  assert(deleteCalls[0].url.includes('/api/v1/media/files/file-4k?delete_files=true&force=false'), 'version delete hits /api/v1/media/files/{fileID}');
  assert.strictEqual(deleteCalls[0].headers['X-API-Key'], 'test-secret-key', 'DELETE sends X-API-Key header');
  assert(!deleteCalls[0].url.includes('api_key='), 'DELETE never puts api_key in query string');
  assert(!elements['cinema-delete-modal'].classList.contains('open'), 'delete modal closes on success');
  assert(elements['cinema-detail-modal'].classList.contains('open'), 'detail modal stays open when another version remains');
  assert(detailReloads >= 1, 'detail modal reloads remaining versions after single file delete');

  // Item delete with 423 Locked keeps modal open, reveals force option, stops active player, and succeeds on force=true retry.
  state.playerActive = true;
  state.playerInfo = { item: { id: 'mov-1', title: '星际穿越', item_type: 'movie' }, file: { id: 'file-1080p' } };
  ctx.openModal('cinema-player-modal');
  ctx.openCinemaDeleteModal({ kind: 'item', itemId: 'mov-1' });
  elements['cinema-delete-force-chk'].checked = false;
  await ctx.confirmCinemaDelete();
  assert.strictEqual(state.playerActive, false, 'active player is stopped BEFORE sending DELETE');
  assert(elements['cinema-delete-modal'].classList.contains('open'), '423 Locked keeps delete modal open for force retry');
  assert.strictEqual(elements['cinema-delete-force-wrap'].style.display, '', '423 Locked keeps force checkbox visible');
  elements['cinema-delete-force-chk'].checked = true;
  elements['cinema-delete-files-chk'].checked = false;
  await ctx.confirmCinemaDelete();
  assert(deleteCalls[deleteCalls.length - 1].url.includes('/api/v1/media/items/mov-1?delete_files=false&force=true'), 'retry passes delete_files=false&force=true');
  assert(!elements['cinema-delete-modal'].classList.contains('open'), 'delete modal closes after force retry succeeds');
  assert(!elements['cinema-detail-modal'].classList.contains('open'), 'detail modal closes when viewed movie is removed');
  assert.strictEqual(state.cinemaHeroItems.some(x => x.id === 'mov-1'), false, 'deleted item purged from cinemaHeroItems');
  assert.strictEqual(state.cinemaLibraryItems.some(x => x.id === 'mov-1'), false, 'deleted item purged from cinemaLibraryItems');
  assert.strictEqual(state.cinemaLibraryItems.some(x => x.id === 'mov-keep'), true, 'unrelated library item preserved');

  // Series detail renders series, season, and episode delete controls.
  state.cinemaDetail = {
    item: { id: 'ser-1', title: '三体', item_type: 'series', watch_state: {} },
    seasons: [{ id: 'sea-1', season_number: 1, episode_count: 1 }],
    episodes: [{ id: 'ep-1', season_number: 1, episode_number: 1, title: '第一集', runtime_ms: 2700000, watch_state: {} }],
    external_players: [],
    related: []
  };
  state.cinemaDetailSeason = 1;
  ctx.openModal('cinema-detail-modal');
  ctx.renderCinemaDetail();
  assert(elements['cinema-detail-body'].innerHTML.includes('删除整部剧集'), 'series detail renders 删除整部剧集');
  assert(elements['cinema-detail-body'].innerHTML.includes('删除第 1 季'), 'series detail renders season delete button');
  assert(elements['cinema-detail-body'].innerHTML.includes("openCinemaDeleteModal({kind:'episode',itemId:'ep-1'"), 'episode card renders episode delete button');
  ctx.closeModal('cinema-detail-modal');

  console.log('ALL JS BEHAVIORAL ASSERTIONS PASSED');
})().catch(err => {
  console.error(err);
  process.exit(1);
});
`

	tmpDir := t.TempDir()
	scriptPath := filepath.Join(tmpDir, "ui_script.js")
	harnessPath := filepath.Join(tmpDir, "ui_harness.js")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf("write script: %v", err)
	}
	if err := os.WriteFile(harnessPath, []byte(harness), 0o600); err != nil {
		t.Fatalf("write harness: %v", err)
	}

	cmd := exec.Command(nodeBin, harnessPath, scriptPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("JS behavioral tests failed: %v\n%s", err, string(out))
	}
	if !strings.Contains(string(out), "ALL JS BEHAVIORAL ASSERTIONS PASSED") {
		t.Fatalf("unexpected node output:\n%s", string(out))
	}
}

func TestUIOperationGuideStructureAndAssets(t *testing.T) {
	htmlDoc, markup, script := extractUIParts(t)

	// Verify embedded overlay markup, pure vector SVG even-odd scrim, unified bubble card, and entry points.
	for _, needle := range []string{
		`id="guide-topbar-btn"`,
		`onclick="openOperationGuideForCurrentTab()"`,
		`id="velabox-guide-overlay" role="dialog" aria-modal="true"`,
		`id="vg-scrim-svg"`,
		`id="vg-scrim-path" fill-rule="evenodd"`,
		`id="vg-rings-group"`,
		`id="vg-card"`,
		`id="vg-bubble-svg"`,
		`id="vg-bubble-path"`,
		`id="vg-icon-badge"`,
		`id="vg-title"`,
		`id="vg-counter"`,
		`id="vg-skip-btn"`,
		`id="vg-body"`,
		`id="vg-tip"`,
		`id="vg-dots"`,
		`id="vg-prev-btn"`,
		`id="vg-next-btn"`,
		`--vg-scrim-fill:`,
		`--vg-card-bg:`,
		`.vg-spotlight-ring`,
		`prefers-reduced-motion: reduce`,
	} {
		if !strings.Contains(htmlDoc, needle) {
			t.Errorf("expected walkthrough marker %q in embedded index.html", needle)
		}
	}

	// Verify per-page circular '?' help icon buttons exist across all 9 pages.
	helpBtnCount := strings.Count(markup, `class="vg-help-btn"`)
	if helpBtnCount < 9 {
		t.Errorf("expected at least 9 per-page .vg-help-btn buttons, got %d", helpBtnCount)
	}

	// Verify every spotlight target referenced in OPERATION_GUIDE_STEPS exists as data-guide-target="..." in HTML markup.
	stepsStart := strings.Index(script, "const OPERATION_GUIDE_STEPS = [")
	if stepsStart < 0 {
		t.Fatal("missing OPERATION_GUIDE_STEPS in script")
	}
	stepsEnd := strings.Index(script[stepsStart:], "\n    ];")
	if stepsEnd < 0 {
		t.Fatal("unterminated OPERATION_GUIDE_STEPS array in script")
	}
	stepsBlock := script[stepsStart : stepsStart+stepsEnd]

	targetIDRe := regexp.MustCompile(`\{\s*id:\s*'([a-z0-9_.-]+)'\s*,\s*padding:`)
	targetMatches := targetIDRe.FindAllStringSubmatch(stepsBlock, -1)
	if len(targetMatches) < 12 {
		t.Fatalf("expected at least 12 guide target specs in OPERATION_GUIDE_STEPS, got %d", len(targetMatches))
	}
	for _, m := range targetMatches {
		targetAttr := `data-guide-target="` + m[1] + `"`
		if !strings.Contains(markup, targetAttr) {
			t.Errorf("guide target %q referenced in OPERATION_GUIDE_STEPS is missing %s in HTML markup", m[1], targetAttr)
		}
	}

	// Verify persistence key and offline zero-CDN discipline.
	if !strings.Contains(script, `const GUIDE_DISMISSED_KEY = 'velabox_guide_dismissed';`) {
		t.Error("expected GUIDE_DISMISSED_KEY = 'velabox_guide_dismissed'")
	}
	extCDNRe := regexp.MustCompile(`(?i)<(?:script[^>]+src|link[^>]+href)="https?://`)
	if extCDNRe.MatchString(markup) {
		t.Error("embedded index.html must remain 100% offline with zero external CDN script/link tags")
	}
}

func toJSStringArray(items []string) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, s := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('"')
		b.WriteString(strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), `"`, `\"`))
		b.WriteByte('"')
	}
	b.WriteByte(']')
	return b.String()
}
