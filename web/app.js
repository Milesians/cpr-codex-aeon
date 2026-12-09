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

  const bannerEl = document.getElementById("banner");
  const groupsEl = document.getElementById("groups-list");
  const accountsTbody = document.getElementById("accounts-tbody");
  const modelsEl = document.getElementById("models-grid");
  const inpPrefix = document.getElementById("inp-prefix");
  const selEffort = document.getElementById("sel-effort");
  const selTier = document.getElementById("sel-tier");
  const chkMaxCtx = document.getElementById("chk-max-ctx");
  const chkAutoSync = document.getElementById("chk-auto-sync");
  const btnSave = document.getElementById("btn-save");
  const btnSync = document.getElementById("btn-sync");
  const btnRefresh = document.getElementById("btn-refresh");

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

  function renderStats(data) {
    const pubEl = document.getElementById("stat-published");
    const pubHint = document.getElementById("stat-published-hint");
    if (data.published) {
      pubEl.textContent = "已发布";
      pubHint.textContent = data.needsResync
        ? "检测到分组账号变动，待同步"
        : "模型目录与上游适配器在线";
    } else {
      pubEl.textContent = "未开启";
      pubHint.textContent =
        selectedGroupIds.size === 0
          ? "请先勾选至少一个包含 OAuth 账号的分组"
          : "已选分组内暂无可用 OAuth 账号";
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

  function renderAccounts(data) {
    const groupMap = new Map((data.groups || []).map((g) => [g.id, g.name || g.id]));
    const accounts = data.activeAccounts || [];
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
          <button type="button" class="btn btn-secondary btn-sm btn-probe">测试连通</button>
          <span class="probe-result"></span>
        </td>
      `;
      const probeBtn = tr.querySelector(".btn-probe");
      const resultSpan = tr.querySelector(".probe-result");
      probeBtn.addEventListener("click", async () => {
        probeBtn.disabled = true;
        resultSpan.className = "probe-result";
        resultSpan.textContent = "探测中...";
        try {
          const res = await apiRequest("POST", "api/probe", { accountId: a.accountId });
          resultSpan.className = "probe-result ok";
          const ids = (res.models || []).slice(0, 3).map((m) => m.id).join(", ");
          resultSpan.textContent = `连通成功（${res.modelCount} 个模型${ids ? `: ${ids}...` : ""}）`;
        } catch (err) {
          resultSpan.className = "probe-result err";
          resultSpan.textContent = err.message || "探测失败";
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
      div.innerHTML = `
        <div class="model-id">${escapeHtml(m.id)}</div>
        <div class="model-sub">${escapeHtml(m.displayName)}${upstreamHint} · ${ctxK}k 上下文 · 默认 ${escapeHtml(m.defaultEffort)}</div>
      `;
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
      inpPrefix.value =
        typeof data.config?.modelPrefix === "string" ? data.config.modelPrefix : "aeon/";
      selEffort.value = data.config?.defaultEffort || "medium";
      selTier.value = data.config?.defaultServiceTier || "";
      chkMaxCtx.checked = data.config?.maxContextWindow !== false;
      chkAutoSync.checked = data.config?.autoSyncGroups !== false;

      renderStats(data);
      renderGroups(data.groups || []);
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
