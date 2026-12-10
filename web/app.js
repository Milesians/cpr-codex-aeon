(function () {
  "use strict";

  const bridge = window.codexProxyPlugin;

  // 在 CPR 隔离 iframe 中通过 resourceUrl 解析样式表
  if (bridge && typeof bridge.resourceUrl === "function") {
    const cssLink = document.getElementById("app-css");
    if (cssLink) {
      try {
        cssLink.href = bridge.resourceUrl("web/app.css");
      } catch {}
    }
  }

  function applyTheme(theme) {
    document.documentElement.dataset.theme = theme === "dark" ? "dark" : "light";
  }
  if (bridge && bridge.theme) {
    applyTheme(bridge.theme);
  }
  window.addEventListener("codex-proxy-themechange", (ev) => {
    applyTheme(ev?.detail?.theme || bridge?.theme || "light");
  });

  async function apiRequest(method, path, bodyObj) {
    if (!bridge || typeof bridge.request !== "function") {
      throw new Error("未检测到 CPR 插件宿主桥（window.codexProxyPlugin）");
    }
    const init = { method, path };
    if (bodyObj !== undefined) {
      init.contentType = "application/json";
      init.body = JSON.stringify(bodyObj);
    }
    const res = await bridge.request(init);
    const text = new TextDecoder("utf-8").decode(res.body || new ArrayBuffer(0));
    let parsed = null;
    try {
      parsed = text ? JSON.parse(text) : {};
    } catch {
      parsed = null;
    }
    if (!parsed || parsed.ok !== true) {
      const msg = (parsed && parsed.error) || `请求失败（HTTP ${res.status}）`;
      throw new Error(msg);
    }
    return parsed.data;
  }

  let currentState = null;
  const selectedGroupIds = new Set();
  let extraModels = [];
  const accountRowsById = new Map();

  const bannerEl = document.getElementById("banner");
  const groupsEl = document.getElementById("groups-list");
  const accountsTbody = document.getElementById("accounts-tbody");
  const modelsEl = document.getElementById("models-grid");
  const inpPrefix = document.getElementById("inp-prefix");
  const selEffort = document.getElementById("sel-effort");
  const selTier = document.getElementById("sel-tier");
  const chkMaxCtx = document.getElementById("chk-max-ctx");
  const chkAutoSync = document.getElementById("chk-auto-sync");
  const chkStandbyPrewarm = document.getElementById("chk-standby-prewarm");
  const chkZeroUsage = document.getElementById("chk-zero-usage");
  const inpExtraModelId = document.getElementById("inp-extra-model-id");
  const inpExtraModelName = document.getElementById("inp-extra-model-name");
  const btnAddExtraModel = document.getElementById("btn-add-extra-model");
  const extraModelsChips = document.getElementById("extra-models-chips");
  const btnSave = document.getElementById("btn-save");
  const btnSync = document.getElementById("btn-sync");
  const btnRefresh = document.getElementById("btn-refresh");
  const btnProbeAll = document.getElementById("btn-probe-all");

  function showBanner(kind, message) {
    bannerEl.className = `banner ${kind}`;
    bannerEl.textContent = message;
  }

  function hideBanner() {
    bannerEl.className = "banner hidden";
    bannerEl.textContent = "";
  }

  function escapeHtml(s) {
    return String(s ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function formatTime(ms) {
    if (!ms || !Number.isFinite(Number(ms))) return "";
    try {
      const d = new Date(Number(ms));
      return d.toLocaleTimeString([], { hour12: false });
    } catch {
      return "";
    }
  }

  async function copyText(text) {
    if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
      try {
        await navigator.clipboard.writeText(text);
        return true;
      } catch {}
    }
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    let ok = false;
    try {
      ok = document.execCommand("copy");
    } catch {}
    document.body.removeChild(ta);
    return ok;
  }

  function knownBaseModelIds() {
    const set = new Set();
    for (const m of currentState?.models || []) {
      const id = String(m.upstreamId || m.id || "").trim().toLowerCase();
      if (id) set.add(id);
    }
    for (const m of extraModels) {
      const id = String(m.id || "").trim().toLowerCase();
      if (id) set.add(id);
    }
    return set;
  }

  function addExtraModel(entry) {
    const cleanId = String(entry?.id || "").trim();
    if (!cleanId) return false;
    const key = cleanId.toLowerCase();
    if (extraModels.some((m) => String(m.id || "").toLowerCase() === key)) {
      return false;
    }
    const clean = { id: cleanId };
    if (entry.displayName && String(entry.displayName).trim()) {
      clean.displayName = String(entry.displayName).trim();
    }
    if (Number.isInteger(entry.contextWindow) && entry.contextWindow >= 1024) {
      clean.contextWindow = entry.contextWindow;
    }
    if (Number.isInteger(entry.maxContextWindow) && entry.maxContextWindow >= 1024) {
      clean.maxContextWindow = entry.maxContextWindow;
    }
    if (Number.isInteger(entry.maxOutputTokens) && entry.maxOutputTokens >= 256) {
      clean.maxOutputTokens = entry.maxOutputTokens;
    }
    if (entry.defaultEffort) {
      clean.defaultEffort = String(entry.defaultEffort);
    }
    if (Array.isArray(entry.efforts) && entry.efforts.length > 0) {
      clean.efforts = entry.efforts;
    }
    if (typeof entry.imageInput === "boolean") {
      clean.imageInput = entry.imageInput;
    }
    extraModels.push(clean);
    renderExtraModels();
    showBanner("warn", `已添加扩展模型 ${cleanId}，请点击「保存并生效」发布到 CPR 模型目录。`);
    return true;
  }

  function renderExtraModels() {
    extraModelsChips.innerHTML = "";
    if (!extraModels.length) {
      const span = document.createElement("span");
      span.className = "panel-desc";
      span.textContent = "暂无自定义扩展模型（当前使用内置 8 个 Aeon 模型）。";
      extraModelsChips.appendChild(span);
      return;
    }
    for (let i = 0; i < extraModels.length; i += 1) {
      const m = extraModels[i];
      const chip = document.createElement("span");
      chip.className = "chip";
      const label =
        m.displayName && m.displayName !== m.id ? `${m.id} (${m.displayName})` : m.id;
      chip.innerHTML = `<span>${escapeHtml(label)}</span><button type="button" class="chip-remove" title="移除">×</button>`;
      chip.querySelector(".chip-remove").addEventListener("click", () => {
        extraModels.splice(i, 1);
        renderExtraModels();
        showBanner("warn", `已移除扩展模型 ${m.id}，点击「保存并生效」后生效。`);
      });
      extraModelsChips.appendChild(chip);
    }
  }

  function renderStats(data) {
    const pubEl = document.getElementById("stat-published");
    const pubHint = document.getElementById("stat-published-hint");
    const syncTime = formatTime(data.sync?.updatedAtMs);
    const syncSuffix = syncTime ? ` · 最近对账 ${syncTime}` : "";
    if (data.published) {
      pubEl.textContent = "已发布";
      pubHint.textContent = data.needsResync
        ? `检测到分组账号变动，待同步${syncSuffix}`
        : `模型目录与上游适配器在线${syncSuffix}`;
    } else {
      pubEl.textContent = "未开启";
      pubHint.textContent =
        selectedGroupIds.size === 0
          ? "请先勾选至少一个包含 OAuth 账号的分组"
          : `已选分组内暂无可用 OAuth 账号${syncSuffix}`;
    }

    document.getElementById("stat-groups").textContent = String(
      (data.config?.groupIds || []).length,
    );
    document.getElementById("stat-accounts").textContent = String(
      data.registeredAccountCount || 0,
    );
    document.getElementById("stat-accounts-hint").textContent = `总可用 OAuth: ${
      data.totalEligibleOAuth || 0
    }`;
    document.getElementById("stat-models").textContent = data.published
      ? String((data.models || []).length)
      : "0";
    const modelsHint = document.getElementById("stat-models-hint");
    if (modelsHint) {
      modelsHint.textContent =
        data.config?.zeroUsage === true
          ? "走 /v1/responses · 已开启零计费"
          : "走 /v1/responses 协议";
    }
  }

  function renderGroups(groups) {
    if (!groups || groups.length === 0) {
      groupsEl.innerHTML =
        '<div class="empty">CPR 暂无账号分组，请先在「账号分组」页面创建分组并添加 OpenAI OAuth 账号。</div>';
      return;
    }
    groupsEl.innerHTML = "";
    for (const g of groups) {
      const checked = selectedGroupIds.has(g.id);
      const card = document.createElement("label");
      card.className = `group-card${checked ? " selected" : ""}`;
      card.innerHTML = `
        <input type="checkbox" ${checked ? "checked" : ""} />
        <span class="group-dot" style="background:${escapeHtml(g.color || "#3b82f6")}"></span>
        <div class="group-info">
          <div class="group-name">${escapeHtml(g.name || g.id)}</div>
          <div class="group-meta">可用 OAuth: ${g.eligibleOAuthCount}${g.enabled ? "" : " · 已停用"}</div>
        </div>
      `;
      const input = card.querySelector("input");
      input.addEventListener("change", () => {
        if (input.checked) {
          selectedGroupIds.add(g.id);
          card.classList.add("selected");
        } else {
          selectedGroupIds.delete(g.id);
          card.classList.remove("selected");
        }
      });
      groupsEl.appendChild(card);
    }
  }

  function renderProbeCell(cell, res) {
    const { resultSpan, discoverDiv } = cell;
    discoverDiv.innerHTML = "";
    if (!res || res.ok === false) {
      resultSpan.className = "probe-result err";
      resultSpan.textContent = (res && res.error) || "探测失败";
      return;
    }
    resultSpan.className = "probe-result ok";
    const latency = typeof res.latencyMs === "number" ? `${res.latencyMs}ms · ` : "";
    const models = res.models || [];
    const preview = models.slice(0, 3).map((m) => m.id).join(", ");
    resultSpan.textContent = `连通成功（${latency}${res.modelCount} 个模型${preview ? `: ${preview}${models.length > 3 ? "..." : ""}` : ""}）`;

    const known = knownBaseModelIds();
    const discovered = models.filter((m) => m.id && !known.has(String(m.id).toLowerCase()));
    for (const m of discovered.slice(0, 8)) {
      const pill = document.createElement("button");
      pill.type = "button";
      pill.className = "pill-add";
      pill.textContent = `+ ${m.id}`;
      pill.title = `将上游发现的新模型 ${m.id} 加入自定义扩展模型清单`;
      pill.addEventListener("click", () => {
        if (addExtraModel(m)) {
          pill.disabled = true;
          pill.textContent = `✓ ${m.id}`;
        }
      });
      discoverDiv.appendChild(pill);
    }
  }

  function renderAccounts(data) {
    accountRowsById.clear();
    const groupMap = new Map((data.groups || []).map((g) => [g.id, g.name || g.id]));
    const accounts = data.activeAccounts || [];
    btnProbeAll.disabled = accounts.length === 0;
    if (accounts.length === 0) {
      accountsTbody.innerHTML =
        '<tr><td colspan="4" class="empty">当前无生效账号。请在上方勾选包含 OpenAI OAuth 账号的分组并保存。</td></tr>';
      return;
    }
    accountsTbody.innerHTML = "";
    for (const a of accounts) {
      const tr = document.createElement("tr");
      const groupBadges = (a.groupIds || [])
        .map((gid) => `<span class="badge">${escapeHtml(groupMap.get(gid) || gid)}</span>`)
        .join("");
      const nameHtml = `<div><strong>${escapeHtml(a.name || a.accountId)}</strong></div>
        <div class="group-meta">${escapeHtml(a.email || a.accountId)}</div>`;
      const planHtml = `<span class="badge badge-ok">${escapeHtml(a.planType || "oauth")}</span>
        <span class="badge">${escapeHtml(a.credentialState || "active")}</span>`;
      tr.innerHTML = `
        <td>${nameHtml}</td>
        <td>${planHtml}</td>
        <td>${groupBadges || "-"}</td>
        <td>
          <div>
            <button type="button" class="btn btn-secondary btn-sm btn-probe">测试连通</button>
            <span class="probe-result"></span>
          </div>
          <div class="probe-discover"></div>
        </td>
      `;
      const probeBtn = tr.querySelector(".btn-probe");
      const resultSpan = tr.querySelector(".probe-result");
      const discoverDiv = tr.querySelector(".probe-discover");
      const cell = { probeBtn, resultSpan, discoverDiv };
      accountRowsById.set(a.accountId, cell);

      probeBtn.addEventListener("click", async () => {
        probeBtn.disabled = true;
        resultSpan.className = "probe-result";
        resultSpan.textContent = "探测中...";
        discoverDiv.innerHTML = "";
        try {
          const res = await apiRequest("POST", "api/probe", { accountId: a.accountId });
          renderProbeCell(cell, res);
        } catch (err) {
          renderProbeCell(cell, { ok: false, error: err.message || "探测失败" });
        } finally {
          probeBtn.disabled = false;
        }
      });
      accountsTbody.appendChild(tr);
    }
  }

  function renderModels(models, maxCtx) {
    modelsEl.innerHTML = "";
    for (const m of models || []) {
      const div = document.createElement("div");
      div.className = "model-card";
      const ctx = maxCtx ? m.maxContextWindow : m.contextWindow;
      const ctxK = Math.round((ctx || 0) / 1000);
      const upstreamHint =
        m.upstreamId && m.upstreamId !== m.id ? ` · 上游 ${escapeHtml(m.upstreamId)}` : "";
      const customBadge = m.isCustom ? ' <span class="badge badge-warn">自定义</span>' : "";
      div.innerHTML = `
        <div class="model-card-head">
          <div class="model-id">${escapeHtml(m.id)}${customBadge}</div>
          <button type="button" class="btn-copy">复制</button>
        </div>
        <div class="model-sub">${escapeHtml(m.displayName)}${upstreamHint} · ${ctxK}k 上下文 · 默认 ${escapeHtml(m.defaultEffort)}</div>
      `;
      const copyBtn = div.querySelector(".btn-copy");
      copyBtn.addEventListener("click", async () => {
        const ok = await copyText(m.id);
        copyBtn.textContent = ok ? "已复制" : "复制失败";
        setTimeout(() => {
          copyBtn.textContent = "复制";
        }, 1200);
      });
      modelsEl.appendChild(div);
    }
  }

  async function loadStatus() {
    try {
      const data = await apiRequest("GET", "api/status");
      currentState = data;
      selectedGroupIds.clear();
      for (const id of data.config?.groupIds || []) {
        selectedGroupIds.add(id);
      }
      extraModels = Array.isArray(data.config?.extraModels)
        ? data.config.extraModels.map((m) => ({ ...m }))
        : [];
      inpPrefix.value =
        typeof data.config?.modelPrefix === "string" ? data.config.modelPrefix : "aeon/";
      selEffort.value = data.config?.defaultEffort || "medium";
      selTier.value = data.config?.defaultServiceTier || "";
      chkMaxCtx.checked = data.config?.maxContextWindow !== false;
      chkAutoSync.checked = data.config?.autoSyncGroups !== false;
      chkStandbyPrewarm.checked = data.config?.standbyPrewarm === true;
      chkZeroUsage.checked = data.config?.zeroUsage === true;

      renderStats(data);
      renderGroups(data.groups || []);
      renderExtraModels();
      renderAccounts(data);
      renderModels(data.models || [], chkMaxCtx.checked);

      if (data.sync?.lastError) {
        showBanner("warn", `最近后台同步失败：${data.sync.lastError}`);
      } else if (data.needsResync) {
        showBanner("warn", "检测到分组内账号有变化，可点击「立即同步」或等待后台自动刷新。");
      } else {
        hideBanner();
      }
    } catch (err) {
      showBanner("err", `加载状态失败：${err.message}`);
    }
  }

  btnAddExtraModel.addEventListener("click", () => {
    const id = inpExtraModelId.value.trim();
    const displayName = inpExtraModelName.value.trim();
    if (!id) {
      showBanner("warn", "请先输入上游模型 ID（例如 gpt-6.3-sol）。");
      return;
    }
    if (!addExtraModel({ id, displayName })) {
      showBanner("warn", `扩展模型 ${id} 已存在。`);
      return;
    }
    inpExtraModelId.value = "";
    inpExtraModelName.value = "";
  });

  btnProbeAll.addEventListener("click", async () => {
    btnProbeAll.disabled = true;
    for (const cell of accountRowsById.values()) {
      cell.probeBtn.disabled = true;
      cell.resultSpan.className = "probe-result";
      cell.resultSpan.textContent = "批量探测中...";
      cell.discoverDiv.innerHTML = "";
    }
    try {
      const res = await apiRequest("POST", "api/probe-all", {});
      for (const item of res.results || []) {
        const cell = accountRowsById.get(item.accountId);
        if (cell) {
          renderProbeCell(cell, item);
        }
      }
      if (res.failedCount > 0) {
        showBanner(
          "warn",
          `批量探活完成：${res.okCount}/${res.total} 个账号连通，${res.failedCount} 个失败。`,
        );
      } else {
        showBanner("ok", `批量探活全部连通（${res.okCount}/${res.total} 个账号正常）。`);
      }
    } catch (err) {
      showBanner("err", `批量探活失败：${err.message}`);
      for (const cell of accountRowsById.values()) {
        renderProbeCell(cell, { ok: false, error: err.message || "探测失败" });
      }
    } finally {
      for (const cell of accountRowsById.values()) {
        cell.probeBtn.disabled = false;
      }
      btnProbeAll.disabled = accountRowsById.size === 0;
    }
  });

  btnSave.addEventListener("click", async () => {
    btnSave.disabled = true;
    showBanner("warn", "正在保存配置并触发 CPR 热重载...");
    try {
      await apiRequest("POST", "api/config", {
        groupIds: Array.from(selectedGroupIds),
        modelPrefix: inpPrefix.value.trim(),
        defaultEffort: selEffort.value,
        defaultServiceTier: selTier.value,
        maxContextWindow: chkMaxCtx.checked,
        autoSyncGroups: chkAutoSync.checked,
        standbyPrewarm: chkStandbyPrewarm.checked,
        zeroUsage: chkZeroUsage.checked,
        extraModels,
      });
      showBanner("ok", "已保存并触发热重载，正在刷新状态...");
      setTimeout(() => {
        loadStatus();
      }, 800);
    } catch (err) {
      showBanner("err", `保存失败：${err.message}`);
    } finally {
      btnSave.disabled = false;
    }
  });

  btnSync.addEventListener("click", async () => {
    btnSync.disabled = true;
    try {
      const res = await apiRequest("POST", "api/sync", {});
      if (res.resynced) {
        showBanner("ok", `已触发热同步（最新生效账号数：${res.accountCount}），正在刷新...`);
        setTimeout(() => {
          loadStatus();
        }, 800);
      } else {
        showBanner("ok", res.message || "无需同步");
      }
    } catch (err) {
      showBanner("err", `同步失败：${err.message}`);
    } finally {
      btnSync.disabled = false;
    }
  });

  btnRefresh.addEventListener("click", () => {
    loadStatus();
  });

  loadStatus();
})();
