'use strict';
const path = require('path');
const crypto = require('crypto');
const repos = require('../src/services/repos');
const { crearPool, migrar } = require('../src/db');
const { crearApp } = require('../src/app');
const { FuenteStreaming } = require('../src/services/fuente');
const { sembrar } = require('../src/services/seed');

const CLAVE = 'clave-de-prueba-123';
// Pool de códigos solo para pruebas. En producción, los hashes de los códigos del docente están en
// unlockingStreaming/codigos.json; aquí se calculan al vuelo (con un costo de scrypt bajo para que las pruebas sean rápidas).
const CODIGOS_PRUEBA = ['K7QF-M2XA-9TBD', 'H4NP-R8WC-3VZE', 'X9DM-T5JA-6SYG'];
const CODIGO_AJENO = 'B3VC-N7KR-2PXM'; // bien formado pero no pertenece al pool
function crearPoolCodigos(plataforma, codigos = CODIGOS_PRUEBA) {
  const kdf = { algoritmo: 'scrypt', N: 1024, r: 8, p: 1, largo: 32 };
  return {
    plataforma, version: 1, kdf,
    codigos: codigos.map((c, i) => {
      const sal = crypto.randomBytes(16);
      const hash = crypto.scryptSync(c.replace(/-/g, ''), sal, kdf.largo, { N: kdf.N, r: kdf.r, p: kdf.p });
      return { id: `T${String(i + 1).padStart(2, '0')}`, sal: sal.toString('hex'), hash: hash.toString('hex') };
    }),
  };
}
const PLATAFORMA_PRUEBA = 'semanal';
const DATOS_DIR = path.join(__dirname, 'fixtures', 'datos');

const silencio = { info() {}, warn() {}, error() {}, log() {} };

function configPrueba() {
  return {
    port: 0,
    apiKey: CLAVE,
    db: { host: process.env.TEST_DB_HOST || 'localhost', port: Number(process.env.TEST_DB_PORT || 55432), user: 'centro', password: 'test', database: 'centro_datos' },
    aws: { region: 'us-east-1', bucket: 'bucket-de-prueba' },
    kinesisStreamDefault: 'retail-stream',
    datosDir: DATOS_DIR,
    maxEventos: 200000,
    supersetRo: { user: 'superset_ro', password: 'ro-pass', network: 'centro-datos-semanal_net' },
    plataforma: PLATAFORMA_PRUEBA,
    codigosDesbloqueo: crearPoolCodigos(PLATAFORMA_PRUEBA),
    version: 'test',
  };
}

/** Almacén en memoria que reemplaza a S3. */
class AlmacenMemoria {
  constructor() { this.bucket = 'bucket-de-prueba'; this.objetos = new Map(); }
  uri(key) { return `s3://${this.bucket}/${key}`; }
  async subir(key, cuerpo, contentType) { this.objetos.set(key, { cuerpo: Buffer.from(cuerpo), contentType }); return this.uri(key); }
  async eliminar(key) { return this.objetos.delete(key); }
  async crearCarpetas() { return true; }
  async comprobar() { return { ok: true }; }
}

/** Publicador de Kinesis que solo registra lo que recibe. */
class KinesisFalso {
  constructor() { this.publicaciones = []; this.fallar = null; }
  async publicar({ stream, region, eventos }) {
    this.publicaciones.push({ stream, region, eventos });
    if (this.fallar) return { confirmados: [], fallidos: eventos.length, ultimoError: this.fallar };
    return { confirmados: eventos.map((e) => e.id).filter((x) => x !== undefined), fallidos: 0, ultimoError: null };
  }
  async estado() { return { existe: true, estado: 'ACTIVE', shards: 1 }; }
}

async function prepararBase({ sembrarDatos = true } = {}) {
  const cfg = configPrueba();
  const pool = crearPool(cfg.db);
  await pool.query('DROP SCHEMA public CASCADE; CREATE SCHEMA public;');
  await migrar(pool);
  if (sembrarDatos) await sembrar(pool, DATOS_DIR, silencio);
  return { cfg, pool };
}

async function levantarApi({ sembrarDatos = true, rng, desbloqueado = true } = {}) {
  const { cfg, pool } = await prepararBase({ sembrarDatos });
  if (desbloqueado) await repos.guardarConfig(pool, 'fase_streaming', { desde: new Date().toISOString(), seccion: 'PRUEBA', expira: '2999-12-31' });
  const almacen = new AlmacenMemoria();
  const kinesis = new KinesisFalso();
  const fuente = new FuenteStreaming({ pool, config: cfg, kinesis, rng, log: silencio });
  const app = crearApp({ pool, config: cfg, almacen, kinesis, fuente, log: silencio });
  const server = await new Promise((resolve) => { const s = app.listen(0, '127.0.0.1', () => resolve(s)); });
  const base = `http://127.0.0.1:${server.address().port}/api`;

  async function llamar(metodo, ruta, { cuerpo, clave = CLAVE } = {}) {
    const headers = {};
    if (clave) headers['x-api-key'] = clave;
    let body;
    if (cuerpo !== undefined) { headers['content-type'] = 'application/json'; body = JSON.stringify(cuerpo); }
    const r = await fetch(base + ruta, { method: metodo, headers, body });
    const texto = await r.text();
    let json = null;
    try { json = JSON.parse(texto); } catch (_) { /* respuesta sin JSON */ }
    return { status: r.status, json, texto };
  }

  async function cerrar() {
    await fuente.detener();
    await new Promise((r) => server.close(r));
    await pool.end();
  }
  return { cfg, pool, almacen, kinesis, fuente, llamar, cerrar };
}

const esperar = (ms) => new Promise((r) => setTimeout(r, ms));

module.exports = { CODIGOS_PRUEBA, CODIGO_AJENO, crearPoolCodigos, CLAVE, DATOS_DIR, configPrueba, AlmacenMemoria, KinesisFalso, prepararBase, levantarApi, esperar, silencio };
