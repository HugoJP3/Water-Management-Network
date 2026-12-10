// app.js - Front de Water Management (Release 2).
// Todo lo que se ve sale de API_Central: cada 2 s se piden estado, estaciones,
// operarios, clima y auditoría. Los textos se pintan con textContent (nunca
// innerHTML con datos), así un dato malicioso no puede inyectar HTML/JS.
"use strict";

// Dirección de API_Central: la de config.js o, si no hay, la misma IP del Front y el puerto 8444
const API = (window.WM_API || `https://${location.hostname}:8444`).replace(/\/$/, "");
const REFRESCO_MS = 2000;
const LABEL = {
  DISPONIBLE: "Disponible", REGANDO: "Regando", FUGA: "Fuga / avería",
  FUERA_DE_SERVICIO: "Fuera de servicio", DESCONECTADA: "Desconectada",
};

let credenciales = null;       // "Basic ..." solo en memoria (se pierde al recargar)
let ultimoAuditId = null;

// ------------------------------------------------------------- utilidades
function el(tag, cls, text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined && text !== null) e.textContent = text;
  return e;
}
function td(text, cls) { return el("td", cls, text); }
function td2(l1, l2, cls) {
  const c = el("td", cls, l1);
  if (l2) c.appendChild(el("span", "line2", l2));
  return c;
}
function badge(text, cls) { return el("span", "badge " + cls, text); }
// "2026-12-04T16:36:24" -> "04/12 16:36:24"
function hora(iso) {
  if (!iso) return "—";
  const [f, h] = iso.split("T");
  const [, m, d] = f.split("-");
  return `${d}/${m} ${h || ""}`.trim();
}
function toast(texto) {
  const t = document.getElementById("toast");
  t.textContent = texto;
  t.classList.remove("hidden");
  clearTimeout(toast._t);
  toast._t = setTimeout(() => t.classList.add("hidden"), 5000);
}

async function api(path, opts = {}) {
  const r = await fetch(API + path, opts);
  let body = null;
  try { body = await r.json(); } catch (_) { /* sin JSON */ }
  if (!r.ok) throw Object.assign(new Error((body && body.error) || `HTTP ${r.status}`), { status: r.status });
  return body;
}

// --------------------------------------------------------------- pintado
function pintarServicios(st, apiOk) {
  const set = (id, clase, title) => {
    const e = document.getElementById(id);
    e.className = "svc " + clase;
    e.title = title || "";
  };
  set("svcApi", apiOk ? "on" : "off", apiOk ? "Conectado" : "Sin conexión");
  if (!st) { set("svcCentral", "warn", "Desconocido"); set("svcWeather", "warn", "Desconocido"); return; }
  set("svcCentral", st.central.online ? "on" : "off", "Último latido: " + (st.central.last_seen || "nunca"));
  const w = st.weather_office;
  set("svcWeather", !w.online ? "off" : (w.ok ? "on" : "warn"), w.message || "");
}

function banner(texto, clase, enlace) {
  const b = document.getElementById("banner");
  b.replaceChildren();
  if (!texto) { b.classList.add("hidden"); return; }
  b.className = "banner " + clase;
  b.appendChild(document.createTextNode(texto + " "));
  if (enlace) {
    const a = el("a", null, enlace.texto);
    a.href = enlace.href; a.target = "_blank"; a.rel = "noopener";
    b.appendChild(a);
  }
}

function pintarKpis(st, stations) {
  const k = document.getElementById("kpis");
  k.replaceChildren();
  const alertas = stations.filter(s => s.weather.alert).length;
  const datos = [["Estaciones", stations.length, ""]]
    .concat(Object.keys(LABEL).map(s => [LABEL[s], (st.summary || {})[s] || 0, "k-" + s]))
    .concat([["Alertas climáticas", alertas, "k-alert"]]);
  for (const [l, n, c] of datos) {
    const d = el("div", "kpi " + c);
    d.appendChild(el("div", "n", n));
    d.appendChild(el("div", "l", l));
    k.appendChild(d);
  }
}

function mensajes(st, stations, apiOk) {
  // Mensajes que pide la guía, deducidos del estado que da API_Central
  const out = [];
  if (!apiOk) out.push(["error", "Imposible conectar con API_Central."]);
  if (st && !st.central.online) out.push(["error", "Imposible conectar con WM_Central. Los datos pueden no estar actualizados."]);
  if (st && !st.weather_office.online) out.push(["warn", "WM_W (oficina meteorológica) no disponible: sin datos de clima."]);
  else if (st && !st.weather_office.ok) out.push(["error", st.weather_office.message || "Imposible acceder al clima."]);
  for (const s of stations) {
    const a = s.activation;
    if (a.crypto_error) out.push(["error", `Imposible conectar con ${s.id}. Mensajes no comprensibles (${a.crypto_error}).`]);
    if (s.status === "FUERA_DE_SERVICIO") {
      const por = a.key_revoked ? "claves revocadas: falta reautenticar el Monitor"
        : s.blocked ? "bloqueada desde CENTRAL"
        : s.weather.alert ? `alerta climática en ${s.weather.city || s.location}: ${s.weather.reason}` : "";
      out.push(["warn", `${s.id} no disponible. WS fuera de servicio${por ? " (" + por + ")" : ""}.`]);
    }
    if (s.status === "REGANDO" && s.weather.alert)
      out.push(["warn", `${s.id}: alerta climática; el riego en curso termina con normalidad y después quedará fuera de servicio.`]);
    if (s.status === "FUGA") out.push(["error", `${s.id}: fuga o avería detectada.`]);
    if (!s.registry.token_valid) out.push(["info", `${s.id}: token caducado; debe renovarlo en WM_Registry para volver a autenticarse.`]);
  }
  const ul = document.getElementById("messages");
  ul.replaceChildren();
  if (!out.length) out.push(["ok", "Todo en orden: sin incidencias."]);
  for (const [c, t] of out) ul.appendChild(el("li", c, t));
}

function pintarEstaciones(stations, centralOk) {
  const tb = document.getElementById("stations");
  tb.replaceChildren();
  if (!stations.length) {
    const tr = el("tr"); const c = td("No hay estaciones dadas de alta en WM_Registry", "muted");
    c.colSpan = 8; tr.appendChild(c); tb.appendChild(tr); return;
  }
  for (const s of stations) {
    const tr = el("tr");
    tr.appendChild(td(s.id));
    tr.appendChild(td(s.location));
    const cEstado = el("td"); cEstado.appendChild(badge(LABEL[s.status] || s.status, "b-" + s.status));
    tr.appendChild(cEstado);

    const r = s.registry;
    tr.appendChild(td2("Alta: " + hora(r.registered_at),
      r.token_valid ? "Token válido hasta " + hora(r.token_expires) : "Token CADUCADO"));

    const a = s.activation;
    const act = a.key_revoked ? "Claves REVOCADAS"
      : a.crypto_error ? "⚠ Mensajes no comprensibles"
      : a.authenticated ? "Autenticada" : "No autenticada";
    tr.appendChild(td2(act, a.has_key ? "Clave simétrica entregada " + hora(a.key_issued_at) : "Sin clave de cifrado",
      a.crypto_error || a.key_revoked ? "lvl-ERROR" : ""));

    const w = s.weather;
    const cClima = el("td");
    if (w.city) {
      cClima.appendChild(document.createTextNode(`${w.city} · ${w.temp != null ? w.temp.toFixed(1) + " ºC" : "—"} `));
      cClima.appendChild(w.alert ? badge("ALERTA: " + w.reason, "b-alert") : badge(w.reason || "Favorable", "b-ok"));
    } else cClima.appendChild(el("span", "muted", "Sin datos"));
    tr.appendChild(cClima);

    tr.appendChild(s.watering
      ? td2(`${s.watering.operator}`, `${s.watering.flow.toFixed(1)} L/min · ${s.watering.volume.toFixed(1)} L`)
      : td("—", "muted"));

    const cBtn = el("td");
    if (s.watering) {
      const b = el("button", "btn stop", "⏹ Parar");
      b.disabled = !centralOk;
      b.title = centralOk ? "Parar el riego en curso" : "WM_Central no disponible";
      b.addEventListener("click", () => parar(s.id));
      cBtn.appendChild(b);
    }
    tr.appendChild(cBtn);
    tb.appendChild(tr);
  }
}

function pintarOperarios(ops) {
  const tb = document.getElementById("operators");
  tb.replaceChildren();
  // Primero los que están regando
  ops = ops.slice().sort((a, b) => (b.watering_at.length > 0) - (a.watering_at.length > 0));
  for (const o of ops) {
    const tr = el("tr");
    tr.appendChild(td(o.id));
    tr.appendChild(td(o.name || "—", o.name ? "" : "muted"));
    tr.appendChild(td(o.watering_at.length ? o.watering_at.join(", ") : "—", o.watering_at.length ? "" : "muted"));
    tb.appendChild(tr);
  }
}

function pintarClima(st, stations) {
  const p = document.getElementById("weatherOffice");
  const w = st ? st.weather_office : null;
  p.textContent = !w ? "" : !w.online ? "WM_W no está enviando datos."
    : (w.ok ? "WM_W activo" : "WM_W con incidencias") + (w.message ? ": " + w.message : "")
      + " · último aviso " + hora(w.last_seen);
  const tb = document.getElementById("weather");
  tb.replaceChildren();
  for (const s of stations) {
    const x = s.weather;
    const tr = el("tr");
    tr.appendChild(td(s.id));
    tr.appendChild(td(x.city || s.location));
    tr.appendChild(td(x.temp != null ? x.temp.toFixed(1) + " ºC" : "—"));
    const c = el("td");
    c.appendChild(x.city ? (x.alert ? badge("ALERTA: " + x.reason, "b-alert") : badge("Favorable", "b-ok"))
                         : el("span", "muted", "Sin datos"));
    tr.appendChild(c);
    tr.appendChild(td(hora(x.updated), "muted"));
    tb.appendChild(tr);
  }
}

function pintarAuditoria(rows) {
  if (rows.length && rows[0].id === ultimoAuditId) return;   // nada nuevo
  ultimoAuditId = rows.length ? rows[0].id : null;
  const tb = document.getElementById("audit");
  tb.replaceChildren();
  for (const a of rows) {
    const tr = el("tr");
    tr.appendChild(td(hora(a.ts)));
    tr.appendChild(td(a.source));
    tr.appendChild(td(a.level, "lvl-" + a.level));
    tr.appendChild(td(a.action));
    tr.appendChild(td(`${a.actor || "—"} · ${a.ip || "—"}`));
    tr.appendChild(td(a.detail || ""));
    tb.appendChild(tr);
  }
}

// --------------------------------------------------------------- bucle
async function refrescar() {
  document.getElementById("clock").textContent = new Date().toLocaleTimeString("es-ES");
  try {
    const [st, stations, ops, audit] = await Promise.all([
      api("/api/status"), api("/api/stations"), api("/api/operators"), api("/api/audit?limit=40")]);
    pintarServicios(st, true);
    banner(st.central.online ? "" : "WM_Central no disponible: se muestra el último estado conocido.", "warn");
    pintarKpis(st, stations);
    mensajes(st, stations, true);
    pintarEstaciones(stations, st.central.online);
    pintarOperarios(ops);
    pintarClima(st, stations);
    pintarAuditoria(audit);
  } catch (e) {
    pintarServicios(null, false);
    // Lo más habitual la primera vez: el navegador aún no confía en el
    // certificado autofirmado de API_Central (es otro puerto = otro origen)
    banner("Imposible conectar con API_Central. Si es la primera vez, abre", "error",
           { texto: `${API}/api/status y acepta su certificado; después vuelve aquí.`, href: API + "/api/status" });
    mensajes(null, [], false);
  } finally {
    setTimeout(refrescar, REFRESCO_MS);
  }
}

// ------------------------------------------------- login y parar riego
function abrirLogin() {
  document.getElementById("loginErr").textContent = "";
  document.getElementById("loginDlg").showModal();
}

async function parar(ws) {
  if (!credenciales) { abrirLogin(); toast("Inicia sesión como administrador para parar riegos."); return; }
  if (!confirm(`¿Parar el riego en curso de ${ws}?`)) return;
  try {
    const r = await api(`/api/stations/${encodeURIComponent(ws)}/stop`,
                        { method: "POST", headers: { Authorization: credenciales } });
    toast(`✅ ${r.result}`);
  } catch (e) {
    if (e.status === 401) { credenciales = null; actualizarBotonLogin(); abrirLogin(); }
    toast(`❌ No se pudo parar el riego de ${ws}: ${e.message}`);
  }
}

function actualizarBotonLogin() {
  document.getElementById("btnLogin").textContent = credenciales ? "🔓 Salir (admin)" : "🔐 Admin";
}

document.getElementById("btnLogin").addEventListener("click", () => {
  if (credenciales) { credenciales = null; actualizarBotonLogin(); toast("Sesión cerrada"); }
  else abrirLogin();
});
document.getElementById("loginCancel").addEventListener("click", () => document.getElementById("loginDlg").close());
document.getElementById("loginForm").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const u = document.getElementById("loginUser").value, p = document.getElementById("loginPass").value;
  const cab = "Basic " + btoa(unescape(encodeURIComponent(u + ":" + p)));
  try {
    await api("/api/login", { method: "POST", headers: { Authorization: cab } });
    credenciales = cab;
    document.getElementById("loginPass").value = "";
    document.getElementById("loginDlg").close();
    actualizarBotonLogin();
    toast("Sesión de administrador iniciada");
  } catch (e) {
    document.getElementById("loginErr").textContent =
      e.status === 401 ? "Usuario o contraseña incorrectos" : "Imposible conectar con API_Central";
  }
});

refrescar();
