const $ = (id) => document.getElementById(id);
const NOMBRES = { RAFAGA: "Ráfaga", VIAJE_IMPOSIBLE: "Viaje imposible", MONTO_INUSUAL: "Monto inusual" };
const soles = new Intl.NumberFormat("es-PE", { style: "currency", currency: "PEN" });
const hora = new Intl.DateTimeFormat("es-PE", { timeStyle: "medium" });
const ventanas = new Map();
const alertas = new Map();

function elemento(tag, texto, clase) {
  const e = document.createElement(tag);
  e.textContent = texto; // textContent y no innerHTML: el contenido viene de fuera
  if (clase) e.className = clase;
  return e;
}

function pintarAlertas() {
  const abiertas = [...alertas.values()].filter((a) => (a.estado ?? "ABIERTA") === "ABIERTA")
    .sort((a, b) => new Date(b.momento) - new Date(a.momento)).slice(0, 50);
  $("abiertas").textContent = abiertas.length;
  $("vacio").hidden = abiertas.length > 0;
  $("lista").replaceChildren(...abiertas.map((a) => {
    const fila = document.createElement("li");
    const detalle = elemento("span", a.detalle);
    detalle.append(elemento("small", `${a.tarjeta} · ${hora.format(new Date(a.momento))}`));
    const acciones = document.createElement("span");
    for (const [estado, texto] of [["FRAUDE", "Es fraude"], ["DESCARTADA", "Descartar"]]) {
      const boton = elemento("button", texto);
      boton.onclick = () => resolver(a, estado);
      acciones.append(boton, " ");
    }
    fila.append(elemento("span", NOMBRES[a.tipo] ?? a.tipo, `tipo ${a.tipo}`), detalle, elemento("span", soles.format(a.monto), "monto"), acciones);
    return fila;
  }));
}

function pintarActividad() {
  const ultimas = [...ventanas.values()].sort((a, b) => new Date(a.desde) - new Date(b.desde)).slice(-30);
  const actual = ultimas.at(-1);
  $("ritmo").textContent = (actual.cantidad / 10).toLocaleString("es-PE");
  $("monto").textContent = soles.format(actual.monto);
  const tope = Math.max(...ultimas.map((v) => v.cantidad), 1);
  $("grafico").replaceChildren(...ultimas.map((v, i) => {
    const barra = document.createElementNS("http://www.w3.org/2000/svg", "rect");
    const alto = (v.cantidad / tope) * 104;
    for (const [k, x] of Object.entries({ x: i * 20 + 3, y: 120 - alto, width: 14, height: alto, rx: 2 })) barra.setAttribute(k, x);
    return barra;
  }));
}

async function resolver(alerta, estado) {
  const r = await fetch(`api/alertas/${alerta.id}/resolver`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ estado }),
  });
  if (r.ok) alerta.estado = estado;
  else await cargar(); // otra persona la resolvió antes
  pintarAlertas();
}

async function cargar() {
  for (const a of await (await fetch("api/alertas")).json()) alertas.set(a.id, a);
  pintarAlertas();
}

const flujo = new EventSource("api/alertas/en-vivo");
flujo.onopen = () => { $("conexion").textContent = "En vivo"; $("conexion").className = "viva"; cargar(); };
flujo.onerror = () => { $("conexion").textContent = "Reconectando…"; $("conexion").className = ""; };
flujo.addEventListener("alerta", (e) => { const a = JSON.parse(e.data); if (!alertas.has(a.id)) alertas.set(a.id, a); pintarAlertas(); });
flujo.addEventListener("resumen", (e) => {
  const v = JSON.parse(e.data);
  ventanas.set(v.desde, v);
  if (ventanas.size > 60) ventanas.delete([...ventanas.keys()].sort()[0]);
  pintarActividad();
});
