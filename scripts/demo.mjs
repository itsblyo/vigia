// Simula compras normales y tres fraudes: node scripts/demo.mjs [segundos]
import { readFileSync } from "node:fs";
import { randomUUID } from "node:crypto";

const env = Object.fromEntries(readFileSync(new URL("../.env", import.meta.url), "utf8")
  .split(/\r?\n/).filter((l) => /^\w+=/.test(l)).map((l) => [l.slice(0, l.indexOf("=")), l.slice(l.indexOf("=") + 1)]));
const segundos = Number(process.argv[2] ?? 20);
const PIURA = [-5.1945, -80.6328];
const LIMA = [-12.0464, -77.0428];
const corrida = randomUUID().slice(0, 4);
const esperar = (ms) => new Promise((listo) => setTimeout(listo, ms));

async function comprar(tarjeta, monto, [latitud, longitud] = PIURA, haceSegundos = 0) {
  const r = await fetch("http://localhost:9480/api/transacciones", {
    method: "POST", headers: { "content-type": "application/json", "x-api-key": env.API_KEY },
    body: JSON.stringify({ id: randomUUID(), tarjeta: `tar_${corrida}${tarjeta}`, monto: Number(monto.toFixed(2)),
      comercio: "Comercio de ejemplo", latitud, longitud, momento: new Date(Date.now() - haceSegundos * 1000).toISOString() }),
  });
  if (r.status !== 202) throw new Error(`Ingesta respondió ${r.status}: ${await r.text()}`);
}
async function alertas() {
  const r = await fetch("http://localhost:9482/api/alertas", {
    headers: { authorization: `Basic ${Buffer.from(`analista:${env.CLAVE_PANEL}`).toString("base64")}` } });
  return (await r.json()).filter((a) => a.tarjeta.startsWith(`tar_${corrida}`));
}

for (let i = 12; i > 0; i--) await comprar("monto", 40 + (i % 3) * 5, PIURA, i * 600); // su gasto habitual
let enviadas = 0;
const fin = Date.now() + segundos * 1000;
for (let i = 0; Date.now() < fin || i <= 35; i++) { // los tres fraudes siempre salen
  const ritmo = 6 + Math.round(5 * Math.sin(i / 9)) + Math.floor(Math.random() * 3);
  await Promise.all(Array.from({ length: ritmo }, () => comprar(`n${enviadas++}`, 5 + Math.random() * 180)));
  if (i === 15) for (let k = 0; k < 5; k++) await comprar("rafaga", 25);
  if (i === 25) { await comprar("viaje", 60, PIURA, 300); await comprar("viaje", 80, LIMA); }
  if (i === 35) await comprar("monto", 1250);
  await esperar(200);
}
let vistas = [];
for (let i = 0; i < 40 && vistas.length < 3; i++) { await esperar(500); vistas = await alertas(); }
const tipos = vistas.map((a) => a.tipo).sort().join(", ");
const bien = tipos === "MONTO_INUSUAL, RAFAGA, VIAJE_IMPOSIBLE";
console.log(`${enviadas} compras normales, sin falsas alarmas: ${bien ? "bien" : "MAL"}`);
for (const a of vistas) console.log(`  ${a.tipo}: ${a.detalle}`);
if (!bien) process.exitCode = 1;
