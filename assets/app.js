/* ETF 净申购跟踪看板 —— 纯静态，无外部依赖 */
(function () {
  "use strict";

  var D = window.ETF_DATA;
  var COLORS = {
    inst: "#2b4a7d",
    retail: "#e08a3c",
    grid: "#eceef1",
    axis: "#c9cdd4",
    axisText: "#9aa0a9",
    pos: "#d93a2b",
    neg: "#0f9d58"
  };
  var MONTH_CN = ["1月", "2月", "3月", "4月", "5月", "6月", "7月", "8月", "9月", "10月", "11月", "12月"];
  var GROUP_ORDER = {};
  var state = { tab: "flow", group: "all" };

  /* ---------------- 工具 ---------------- */
  function $(sel, root) { return (root || document).querySelector(sel); }
  function el(tag, cls, text) {
    var n = document.createElement(tag);
    if (cls) n.className = cls;
    if (text != null) n.textContent = text;
    return n;
  }
  function md(iso) {
    if (!iso) return "";
    var p = iso.split("-");
    return parseInt(p[1], 10) + "/" + parseInt(p[2], 10);
  }
  function fmtNum(v, small) {
    if (v == null || isNaN(v)) return "—";
    var a = Math.abs(v);
    var dec = small === undefined ? (a < 10 ? 1 : 0) : small;
    var s = a.toFixed(dec);
    if (a >= 1000) {
      var parts = s.split(".");
      parts[0] = parts[0].replace(/\B(?=(\d{3})+(?!\d))/g, ",");
      s = parts.join(".");
    }
    if (dec > 0) s = s.replace(/\.0+$/, "");
    return s;
  }
  function fmtSigned(v, small) {
    if (v == null || isNaN(v)) return "—";
    var s = fmtNum(v, small);
    if (Math.abs(v) < 0.05) return "0";
    return (v > 0 ? "+" : "-") + s;
  }
  function clsSign(v) {
    if (v == null || isNaN(v) || Math.abs(v) < 0.05) return "zero";
    return v > 0 ? "pos" : "neg";
  }
  function fmtDate(iso) { return iso ? iso.replace(/-/g, "/") : ""; }

  /* ---------------- 顶部 ---------------- */
  function initHeader() {
    $("#asof").textContent = "数据截至 " + fmtDate(D.meta.tradeDate) +
      " · 更新 " + fmtDate((D.meta.updatedAt || "").slice(0, 10)) +
      " " + (D.meta.updatedAt || "").slice(11);
    document.title = "ETF 净申购跟踪 · " + D.meta.tradeDate;
    var f = $("#foot-note");
    if (f) {
      f.textContent = "数据来源：上海证券交易所 / 深圳证券交易所 ETF 份额，天天基金净值与持有人结构 · 更新于 " +
        fmtDate((D.meta.updatedAt || "").slice(0, 10)) + " · 本页仅为数据跟踪，不构成任何投资建议";
    }
  }

  /* ---------------- 主表 ---------------- */
  var WIN_KEYS = ["w0", "w1", "d20", "m3", "ytd"];

  function winSub(key) {
    var w = D.windows[key];
    return md(w.start) + "–" + md(w.end);
  }

  function renderFlowTable() {
    var head = $("#flow-thead");
    head.innerHTML = "";
    var tr = el("tr");
    tr.appendChild(el("th", null, "指数分组"));
    tr.appendChild(el("th", null, "样本规模(亿)"));
    WIN_KEYS.forEach(function (k) {
      var th = el("th");
      th.appendChild(document.createTextNode(D.windows[k].label));
      var s = el("span", "sub", winSub(k));
      th.appendChild(s);
      tr.appendChild(th);
    });
    head.appendChild(tr);

    var tb = $("#flow-tbody");
    tb.innerHTML = "";

    // 合计行置顶（位于表头之下、各分组之上）
    var trTotal = el("tr", "total-row");
    trTotal.appendChild(el("td", null, "合计"));
    trTotal.appendChild(el("td", null, fmtNum(D.total.scale, 0)));
    WIN_KEYS.forEach(function (k) {
      var v = D.total.flows[k];
      trTotal.appendChild(el("td", clsSign(v) + " num", fmtSigned(v)));
    });
    tb.appendChild(trTotal);

    D.groups.forEach(function (g) {
      var r = el("tr");
      r.appendChild(el("td", null, g.name));
      r.appendChild(el("td", "dim", fmtNum(g.scale, 0)));
      WIN_KEYS.forEach(function (k) {
        var v = g.flows[k];
        r.appendChild(el("td", clsSign(v) + " num", fmtSigned(v)));
      });
      tb.appendChild(r);
    });

    var tf = $("#flow-tfoot");
    if (tf) tf.innerHTML = "";
  }

  /* ---------------- 机构 / 个人 折线图 ---------------- */
  var chartHandlers = null;

  function niceStep(span) {
    var raw = span / 5;
    var cands = [100, 200, 250, 500, 1000, 2000, 2500, 5000, 10000];
    for (var i = 0; i < cands.length; i++) if (cands[i] >= raw) return cands[i];
    return 20000;
  }

  function renderChart() {
    var host = $("#chart");
    if (!host) return;
    host.innerHTML = "";
    var S = D.series;
    var W = host.clientWidth || 900;
    var H = W < 640 ? 260 : 360;
    var padL = W < 640 ? 46 : 58, padR = W < 640 ? 48 : 72, padT = 14, padB = 30;
    var iw = W - padL - padR, ih = H - padT - padB;
    var n = S.dates.length;
    if (!n) return;

    var vals = S.inst.concat(S.retail);
    var vmin = Math.min.apply(null, vals), vmax = Math.max.apply(null, vals);
    vmin = Math.min(vmin, 0); vmax = Math.max(vmax, 0);
    var stepv = niceStep(vmax - vmin || 1);
    var lo = Math.floor(vmin / stepv) * stepv;
    var hi = Math.ceil(vmax / stepv) * stepv;
    if (hi === lo) hi = lo + stepv;

    function X(i) { return padL + (n === 1 ? iw / 2 : (i / (n - 1)) * iw); }
    function Y(v) { return padT + ih - ((v - lo) / (hi - lo)) * ih; }

    var NS = "http://www.w3.org/2000/svg";
    function svgEl(tag, attrs) {
      var e = document.createElementNS(NS, tag);
      for (var k in attrs) if (attrs.hasOwnProperty(k)) e.setAttribute(k, attrs[k]);
      return e;
    }

    var svg = svgEl("svg", {
      viewBox: "0 0 " + W + " " + H,
      width: W, height: H,
      class: "chart-svg",
      role: "img",
      "aria-label": "机构与个人 ETF 累计净申购对比"
    });

    /* 横向网格 + y 轴刻度 */
    for (var v = lo; v <= hi + 1e-9; v += stepv) {
      var y = Y(v);
      svg.appendChild(svgEl("line", {
        x1: padL, x2: padL + iw, y1: y, y2: y,
        stroke: Math.abs(v) < 1e-9 ? "#c9cdd4" : COLORS.grid,
        "stroke-width": 1,
        "stroke-dasharray": Math.abs(v) < 1e-9 ? "3 3" : "0"
      }));
      var lb = svgEl("text", {
        x: padL - 9, y: y + 4, "text-anchor": "end",
        fill: COLORS.axisText, "font-size": W < 640 ? 10 : 11,
        "font-family": "inherit"
      });
      lb.textContent = (v > 0 ? "+" : v < 0 ? "-" : "") +
        Math.abs(v).toLocaleString("en-US");
      svg.appendChild(lb);
    }

    /* x 轴月份刻度 */
    var seen = {};
    for (var i = 0; i < n; i++) {
      var m = S.dates[i].slice(0, 7);
      if (seen[m]) continue;
      seen[m] = 1;
      var tx = X(i);
      var t = svgEl("text", {
        x: tx, y: H - 9, "text-anchor": "middle",
        fill: COLORS.axisText, "font-size": W < 640 ? 9.5 : 10.5,
        "font-family": "inherit"
      });
      t.textContent = S.dates[i].slice(0, 4) + "-" + S.dates[i].slice(5, 7);
      if (W < 640) t.textContent = S.dates[i].slice(5, 7) === "01" ? S.dates[i].slice(0, 4) : S.dates[i].slice(5, 7);
      svg.appendChild(t);
    }

    /* 折线 */
    function pathOf(arr) {
      var d = "";
      for (var i = 0; i < n; i++) d += (i ? "L" : "M") + X(i).toFixed(2) + " " + Y(arr[i]).toFixed(2);
      return d;
    }
    svg.appendChild(svgEl("path", {
      d: pathOf(S.retail), fill: "none", stroke: COLORS.retail,
      "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round"
    }));
    svg.appendChild(svgEl("path", {
      d: pathOf(S.inst), fill: "none", stroke: COLORS.inst,
      "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round"
    }));

    /* 月末圆点 */
    var monthIdx = {};
    for (var j = n - 1; j >= 0; j--) monthIdx[S.dates[j].slice(0, 7)] = j;
    Object.keys(monthIdx).forEach(function (k) {
      var idx = monthIdx[k];
      svg.appendChild(svgEl("circle", { cx: X(idx), cy: Y(S.inst[idx]), r: 2.6, fill: "#fff", stroke: COLORS.inst, "stroke-width": 1.6 }));
      svg.appendChild(svgEl("circle", { cx: X(idx), cy: Y(S.retail[idx]), r: 2.6, fill: "#fff", stroke: COLORS.retail, "stroke-width": 1.6 }));
    });

    /* 末端数值标注（同时充当图例） */
    var last = n - 1;
    [["inst", S.inst[last], COLORS.inst], ["retail", S.retail[last], COLORS.retail]].forEach(function (p) {
      var ty = Y(p[1]) + 4;
      var tx2 = X(last) + 9;
      if (W < 640) { tx2 = Math.min(tx2, W - 44); }
      var t2 = svgEl("text", {
        x: tx2, y: ty, "text-anchor": "start", fill: p[2],
        "font-size": W < 640 ? 10 : 11.5, "font-weight": 600, "font-family": "inherit"
      });
      t2.textContent = (p[1] > 0 ? "+" : "") + Math.round(p[1]).toLocaleString("en-US");
      svg.appendChild(t2);
    });

    /* 悬停层 */
    var cross = svgEl("line", {
      y1: padT, y2: padT + ih, x1: 0, x2: 0,
      stroke: "#b9bec7", "stroke-width": 1, "stroke-dasharray": "3 3", opacity: 0
    });
    svg.appendChild(cross);
    var hInst = svgEl("circle", { r: 4, fill: COLORS.inst, opacity: 0, stroke: "#fff", "stroke-width": 1.5 });
    var hRet = svgEl("circle", { r: 4, fill: COLORS.retail, opacity: 0, stroke: "#fff", "stroke-width": 1.5 });
    svg.appendChild(hInst);
    svg.appendChild(hRet);
    var hit = svgEl("rect", { x: padL, y: padT, width: iw, height: ih, fill: "transparent" });
    svg.appendChild(hit);

    host.appendChild(svg);
    var tip = $("#chart-tip");

    function showAt(idx, clientX, clientY) {
      idx = Math.max(0, Math.min(n - 1, idx));
      cross.setAttribute("x1", X(idx));
      cross.setAttribute("x2", X(idx));
      cross.setAttribute("opacity", 1);
      hInst.setAttribute("cx", X(idx)); hInst.setAttribute("cy", Y(S.inst[idx])); hInst.setAttribute("opacity", 1);
      hRet.setAttribute("cx", X(idx)); hRet.setAttribute("cy", Y(S.retail[idx])); hRet.setAttribute("opacity", 1);
      var rect = host.getBoundingClientRect();
      tip.innerHTML =
        '<div class="k" style="margin-bottom:4px">' + fmtDate(S.dates[idx]) + '</div>' +
        '<div class="row"><span><i class="dot" style="background:' + COLORS.inst + '"></i>机构</span><b style="color:#9ec2ff">' + fmtSigned(S.inst[idx]) + '</b></div>' +
        '<div class="row"><span><i class="dot" style="background:' + COLORS.retail + '"></i>个人</span><b style="color:#ffc98a">' + fmtSigned(S.retail[idx]) + '</b></div>';
      tip.classList.add("show");
      var px = (clientX != null ? clientX : rect.left + X(idx) * (rect.width / W)) - rect.left;
      var py = (clientY != null ? clientY : rect.top + Y(S.inst[idx]) * (rect.height / H)) - rect.top;
      tip.style.left = Math.max(70, Math.min(rect.width - 70, px)) + "px";
      tip.style.top = (py - 14) + "px";
    }
    function hide() {
      cross.setAttribute("opacity", 0);
      hInst.setAttribute("opacity", 0);
      hRet.setAttribute("opacity", 0);
      tip.classList.remove("show");
    }
    function fromEvent(ev) {
      var rect = svg.getBoundingClientRect();
      var x = (ev.clientX - rect.left) * (W / rect.width);
      var idx = Math.round(((x - padL) / iw) * (n - 1));
      showAt(idx, ev.clientX, ev.clientY);
    }
    hit.addEventListener("mousemove", fromEvent);
    hit.addEventListener("touchstart", function (e) { fromEvent(e.touches[0]); }, { passive: true });
    hit.addEventListener("touchmove", function (e) { fromEvent(e.touches[0]); }, { passive: true });
    hit.addEventListener("mouseleave", hide);
    hit.addEventListener("touchend", hide);
    chartHandlers = { rerender: renderChart };
  }

  /* ---------------- 指标卡 ---------------- */
  function renderSubtitle() {
    var sub = $("#inst-sub");
    if (sub) {
      sub.textContent = "全部样本 ETF 合计 · " + fmtDate(D.meta.chartStart) +
        " 起累计 · 每日净申购累加，单位：亿元";
    }
    var ns = $("#note-chartstart");
    if (ns) ns.textContent = fmtDate(D.meta.chartStart).slice(0, 7);
  }

  function renderStats() {
    var etfs = D.etfs;
    var fullInst = 0, fullRet = 0, half = 0;
    var instScale = 0, retScale = 0;
    etfs.forEach(function (e) {
      if (e.tag === "机构") { fullInst++; instScale += e.scale; }
      else if (e.tag === "个人") { fullRet++; retScale += e.scale; }
      else { half++; instScale += e.scale / 2; retScale += e.scale / 2; }
    });
    var host = $("#stats");
    host.innerHTML = "";
    var items = [
      { k: "机构口径累计净申购（亿元）", v: D.series.inst[D.series.inst.length - 1], cls: "",
        s: fullInst + " 只全额 + " + half + " 只半额 · 折算规模 " + fmtNum(instScale, 0) + " 亿" },
      { k: "个人口径累计净申购（亿元）", v: D.series.retail[D.series.retail.length - 1], cls: "alt",
        s: fullRet + " 只全额 + " + half + " 只半额 · 折算规模 " + fmtNum(retScale, 0) + " 亿" },
      { k: "最近一个月（机构）", v: D.nearMonth.inst, cls: "",
        s: md(D.nearMonth.start) + "–" + md(D.nearMonth.end) },
      { k: "最近一个月（个人）", v: D.nearMonth.retail, cls: "alt",
        s: md(D.nearMonth.start) + "–" + md(D.nearMonth.end) }
    ];
    items.forEach(function (it) {
      var box = el("div", "stat " + it.cls);
      box.appendChild(el("div", "k", it.k));
      var v = el("div", "v " + clsSign(it.v), fmtSigned(it.v));
      box.appendChild(v);
      box.appendChild(el("div", "s", it.s));
      host.appendChild(box);
    });
  }

  /* ---------------- 分组机构/个人表 ---------------- */
  function overallInstShare() {
    var scaleSum = 0, weighted = 0;
    (D.groups || []).forEach(function (g) {
      var s = Number(g.scale || 0);
      scaleSum += s;
      weighted += Number(g.instShare || 0) * s;
    });
    return scaleSum ? weighted / scaleSum : 0;
  }

  // 优先用 payload 里的权威汇总；老数据缺字段时退回逐组相加
  function windowTotal(win, key, rowKey) {
    if (win && typeof win[key] === "number") return win[key];
    var sum = 0;
    (D.instTable || []).forEach(function (r) { sum += Number(r[rowKey] || 0); });
    return sum;
  }

  function instTotalRow() {
    var nm = D.nearMonth || {}, n3 = D.near3M || {}, n1 = D.near1Y || {};
    var s = D.series || { inst: [], retail: [] };
    var cumI = s.inst && s.inst.length ? s.inst[s.inst.length - 1] : null;
    var cumR = s.retail && s.retail.length ? s.retail[s.retail.length - 1] : null;
    return {
      share: overallInstShare(),
      mi: windowTotal(nm, "inst", "instMonthly"), mr: windowTotal(nm, "retail", "retailMonthly"),
      m3i: windowTotal(n3, "inst", "inst3M"), m3r: windowTotal(n3, "retail", "retail3M"),
      y1i: windowTotal(n1, "inst", "inst1Y"), y1r: windowTotal(n1, "retail", "retail1Y"),
      ci: cumI == null ? windowTotal({}, "inst", "instTotal") : cumI,
      cr: cumR == null ? windowTotal({}, "retail", "retailTotal") : cumR
    };
  }

  function renderInstTable() {
    var tb = $("#inst-tbody");
    tb.innerHTML = "";

    // 合计行置顶（位于表头之下、各分组之上），取全样本汇总而非逐组四舍五入后相加
    var t = instTotalRow();
    var trTotal = el("tr", "total-row");
    trTotal.appendChild(el("td", null, "合计"));
    trTotal.appendChild(el("td", "dim", fmtNum(t.share, 1) + "%"));
    [t.mi, t.mr, t.m3i, t.m3r, t.y1i, t.y1r, t.ci, t.cr].forEach(function (v) {
      trTotal.appendChild(el("td", clsSign(v) + " num", fmtSigned(v)));
    });
    tb.appendChild(trTotal);

    D.instTable.forEach(function (r) {
      var tr = el("tr");
      tr.appendChild(el("td", null, r.name));
      tr.appendChild(el("td", "dim", fmtNum(r.instShare, 1) + "%"));
      tr.appendChild(el("td", clsSign(r.instMonthly) + " num", fmtSigned(r.instMonthly)));
      tr.appendChild(el("td", clsSign(r.retailMonthly) + " num", fmtSigned(r.retailMonthly)));
      tr.appendChild(el("td", clsSign(r.inst3M) + " num", fmtSigned(r.inst3M)));
      tr.appendChild(el("td", clsSign(r.retail3M) + " num", fmtSigned(r.retail3M)));
      tr.appendChild(el("td", clsSign(r.inst1Y) + " num", fmtSigned(r.inst1Y)));
      tr.appendChild(el("td", clsSign(r.retail1Y) + " num", fmtSigned(r.retail1Y)));
      tr.appendChild(el("td", clsSign(r.instTotal) + " num", fmtSigned(r.instTotal)));
      tr.appendChild(el("td", clsSign(r.retailTotal) + " num", fmtSigned(r.retailTotal)));
      tb.appendChild(tr);
    });
  }

  /* ---------------- ETF 明细 ---------------- */
  function renderGroupChips() {
    var host = $("#group-chips");
    host.innerHTML = "";
    var all = [{ key: "all", name: "全部", count: D.meta.etfCount }].concat(D.groups.map(function (g) {
      return { key: g.key, name: g.name, count: g.count };
    }));
    all.forEach(function (g) {
      var b = el("button", "chip" + (state.group === g.key ? " on" : ""),
        g.name + (g.count ? " " + g.count : ""));
      b.type = "button";
      b.addEventListener("click", function () {
        state.group = g.key;
        renderGroupChips();
        renderEtfTable();
      });
      host.appendChild(b);
    });
  }

  function tagNode(tag) {
    var cls = tag === "机构" ? "inst" : tag === "个人" ? "retail" : "half";
    return el("span", "tag " + cls, tag);
  }

  function renderEtfTable() {
    var tb = $("#etf-tbody");
    tb.innerHTML = "";
    var rows = D.etfs.filter(function (e) {
      return state.group === "all" || e.group === state.group;
    });
    var gname = {};
    D.groups.forEach(function (g) { gname[g.key] = g.name; });
    rows.forEach(function (e) {
      var tr = el("tr");
      tr.appendChild(el("td", null, e.code));
      var nm = el("td", "dim wrap-cell");
      nm.textContent = e.name;
      tr.appendChild(nm);
      var tk = el("td", "dim wrap-cell track-cell");
      tk.textContent = e.track || gname[e.group] || "—";
      tr.appendChild(tk);
      tr.appendChild(el("td", null, fmtNum(e.scale, 2)));
      tr.appendChild(el("td", "dim", e.instPct == null ? "—" : fmtNum(e.instPct, 1) + "%"));
      var tg = el("td");
      tg.appendChild(tagNode(e.tag));
      tr.appendChild(tg);
      WIN_KEYS.slice(0, 3).forEach(function (k) {
        var v = e.flows[k];
        tr.appendChild(el("td", clsSign(v) + " num", fmtSigned(v)));
      });
      tr.appendChild(el("td", clsSign(e.flows.m3) + " num", fmtSigned(e.flows.m3)));
      tr.appendChild(el("td", clsSign(e.flows.ytd) + " num", fmtSigned(e.flows.ytd)));
      tb.appendChild(tr);
    });
    $("#etf-count").textContent = rows.length + " 只 / 合计 " +
      fmtNum(rows.reduce(function (a, b) { return a + b.scale; }, 0), 1) + " 亿";
  }

  /* ---------------- 导出 CSV ---------------- */
  function download(name, text) {
    var blob = new Blob(["\ufeff" + text], { type: "text/csv;charset=utf-8" });
    var a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = name;
    document.body.appendChild(a);
    a.click();
    setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 1000);
  }
  function csvFlow() {
    var lines = [];
    lines.push(["指数分组", "样本规模(亿)", "本周", "上周", "近20个交易日", "近三个月", "今年以来"].join(","));
    lines.push(["区间", "", winSub("w0"), winSub("w1"), winSub("d20"), winSub("m3"), winSub("ytd")].join(","));
    D.groups.forEach(function (g) {
      lines.push([g.name, g.scale].concat(WIN_KEYS.map(function (k) { return g.flows[k]; })).join(","));
    });
    lines.push(["合计", D.total.scale].concat(WIN_KEYS.map(function (k) { return D.total.flows[k]; })).join(","));
    download("ETF净申购_" + D.meta.tradeDate + ".csv", lines.join("\r\n"));
  }
  function csvInst() {
    var nm = D.nearMonth || {}, n3 = D.near3M || {}, n1 = D.near1Y || {};
    var lines = [];
    lines.push(["指数分组", "机构折算占比(%)",
      "机构近一月", "个人近一月", "机构近三月", "个人近三月", "机构近一年", "个人近一年",
      "机构累计", "个人累计"].join(","));
    lines.push(["区间", "",
      (nm.start || "") + "~" + (nm.end || ""), (nm.start || "") + "~" + (nm.end || ""),
      (n3.start || "") + "~" + (n3.end || ""), (n3.start || "") + "~" + (n3.end || ""),
      (n1.start || "") + "~" + (n1.end || ""), (n1.start || "") + "~" + (n1.end || ""),
      D.meta.chartStart + "~" + D.meta.tradeDate, D.meta.chartStart + "~" + D.meta.tradeDate].join(","));
    var t = instTotalRow();
    lines.push(["合计", fmtNum(t.share, 1),
      t.mi, t.mr, t.m3i, t.m3r, t.y1i, t.y1r, t.ci, t.cr].join(","));
    D.instTable.forEach(function (r) {
      lines.push([r.name, r.instShare, r.instMonthly, r.retailMonthly, r.inst3M, r.retail3M,
        r.inst1Y, r.retail1Y, r.instTotal, r.retailTotal].join(","));
    });
    download("机构个人分指数拆分_" + D.meta.tradeDate + ".csv", lines.join("\r\n"));
  }
  function csvEtf() {
    var gname = {};
    D.groups.forEach(function (g) { gname[g.key] = g.name; });
    var lines = [["代码", "简称", "指数分组", "跟踪指数", "规模(亿)", "份额(亿份)", "单位净值", "机构持有比例(%)",
      "口径标记", "本周", "上周", "近20日", "近三个月", "今年以来"].join(",")];
    D.etfs.forEach(function (e) {
      lines.push([e.code, '"' + e.name + '"', gname[e.group] || "", '"' + (e.track || "") + '"',
        e.scale, e.shares, e.nav, e.instPct == null ? "" : e.instPct, e.tag,
        e.flows.w0, e.flows.w1, e.flows.d20, e.flows.m3, e.flows.ytd].join(","));
    });
    download("ETF样本明细_" + D.meta.tradeDate + ".csv", lines.join("\r\n"));
  }

  /* ---------------- 口径页动态内容 ---------------- */
  function renderDoc() {
    $("#doc-meta").innerHTML =
      '<div class="k">最新交易日</div><div>' + fmtDate(D.meta.tradeDate) + '</div>' +
      '<div class="k">数据更新于</div><div>' + fmtDate((D.meta.updatedAt || "").slice(0, 10)) +
      " " + (D.meta.updatedAt || "").slice(11) + '</div>' +
      '<div class="k">样本 ETF 数量</div><div>' + D.meta.etfCount + ' 只（单只规模 ≥ ' + D.meta.minScale + ' 亿）</div>' +
      '<div class="k">样本合计规模</div><div>' + fmtNum(D.total.scale, 1) + ' 亿元</div>' +
      '<div class="k">累计图起点</div><div>' + fmtDate(D.meta.chartStart) + '</div>' +
      '<div class="k">机构 / 个人阈值</div><div>机构持有 ≥' + D.meta.instHigh + '% 记为机构，&lt;' + D.meta.instLow + '% 记为个人，其余对半</div>';

    var tb = $("#catalog-tbody");
    tb.innerHTML = "";
    var groups = {};
    D.etfs.forEach(function (e) { (groups[e.group] = groups[e.group] || []).push(e); });
    D.groups.forEach(function (g) {
      var list = (groups[g.key] || []).slice().sort(function (a, b) { return b.scale - a.scale; });
      var tr = el("tr");
      var td = el("td", null, g.name);
      tr.appendChild(td);
      var td2 = el("td", "dim mono-sm");
      td2.style.whiteSpace = "normal";
      td2.style.textAlign = "left";
      td2.style.lineHeight = "1.7";
      td2.textContent = list.map(function (e) { return e.code + " " + e.name; }).join("、") || "—";
      tr.appendChild(td2);
      var td3 = el("td", "dim", list.length + " 只 / " + fmtNum(g.scale, 0) + " 亿");
      tr.appendChild(td3);
      tb.appendChild(tr);
    });
  }

  /* ---------------- Tab ---------------- */
  function setTab(name) {
    state.tab = name;
    Array.prototype.forEach.call(document.querySelectorAll(".tab"), function (b) {
      b.classList.toggle("active", b.dataset.tab === name);
    });
    Array.prototype.forEach.call(document.querySelectorAll("[data-panel]"), function (p) {
      p.classList.toggle("hidden", p.dataset.panel !== name);
    });
    if (name === "inst") {
      renderStats();
      renderChart();
    }
    if (location.hash !== "#" + name) history.replaceState(null, "", "#" + name);
    window.scrollTo({ top: 0, behavior: "instant" in window ? "instant" : "auto" });
  }

  /* ---------------- 启动 ---------------- */
  function boot() {
    if (!D || !D.meta) {
      document.body.innerHTML = '<div style="padding:60px;text-align:center;font-family:sans-serif">' +
        '未找到数据文件 data/etf_data.js，请先运行 <code>python scripts/etf_pipeline.py --full</code></div>';
      return;
    }
    initHeader();
    renderSubtitle();
    renderFlowTable();
    renderInstTable();
    renderGroupChips();
    renderEtfTable();
    renderDoc();

    Array.prototype.forEach.call(document.querySelectorAll(".tab"), function (b) {
      b.addEventListener("click", function () { setTab(b.dataset.tab); });
    });
    $("#btn-csv-flow").addEventListener("click", csvFlow);
    $("#btn-csv-etf").addEventListener("click", csvEtf);
    $("#btn-csv-flow2").addEventListener("click", csvInst);

    var t = (location.hash || "").replace("#", "");
    setTab(["flow", "inst", "etf", "doc"].indexOf(t) >= 0 ? t : "flow");

    var rt;
    window.addEventListener("resize", function () {
      if (state.tab !== "inst") return;
      clearTimeout(rt);
      rt = setTimeout(renderChart, 160);
    });
  }

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot);
  else boot();
})();
