'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { levantarApi, configPrueba, CODIGOS_PRUEBA, CODIGO_AJENO, crearPoolCodigos, CLAVE } = require('./helpers');
const { verificarCodigo } = require('../src/services/desbloqueo');

const [PRIMERO, SEGUNDO, TERCERO] = CODIGOS_PRUEBA;
const CARPETA_REAL = path.join(__dirname, '..', '..', 'unlockingStreaming');

test('desbloqueo de streaming', async (t) => {
  const ctx = await levantarApi({ sembrarDatos: false, desbloqueado: false });
  t.after(() => ctx.cerrar());
  const { llamar } = ctx;

  await t.test('al inicio solo batch está habilitado', async () => {
    const r = await llamar('GET', '/sistema/fases', { clave: '' });
    assert.equal(r.status, 200);
    assert.equal(r.json.batch.habilitado, true);
    assert.equal(r.json.streaming.habilitado, false);
  });

  await t.test('las rutas de streaming responden 423 mientras esté bloqueado, incluso con la clave', async () => {
    for (const [metodo, ruta] of [['GET', '/streaming/eventos'], ['GET', '/streaming/feed'], ['GET', '/streaming/estado'],
      ['POST', '/streaming/fuente'], ['POST', '/streaming/exportar']]) {
      const r = await llamar(metodo, ruta, { cuerpo: metodo === 'POST' ? {} : undefined });
      assert.equal(r.status, 423, `${metodo} ${ruta}`);
      assert.match(r.json.error, /bloquead[oa]/);
    }
  });

  await t.test('batch no se ve afectado', async () => {
    const r = await llamar('GET', '/batch/resumen', { clave: '' });
    assert.equal(r.status, 200);
  });

  await t.test('desbloquear no pide la clave de acceso: un código incorrecto da un error de código, no de clave', async () => {
    const r = await llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: CODIGO_AJENO }, clave: '' });
    assert.equal(r.status, 403);
    assert.match(r.json.error, /código/);
  });

  await t.test('rechaza códigos inválidos', async () => {
    const casos = [
      ['sin código', undefined, 400],
      ['texto cualquiera', 'hola', 400],
      ['un carácter de menos', PRIMERO.slice(0, -1), 400],
      ['signos que no son letras ni números', 'K7QF-M2XA-9T!D', 400],
      ['bien formado pero que no es del pool', CODIGO_AJENO, 403],
      ['un carácter distinto', 'K7QF-M2XA-9TBE', 403],
    ];
    for (const [nombre, codigo, esperado] of casos) {
      const r = await llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo }, clave: '' });
      assert.equal(r.status, esperado, nombre);
    }
    assert.equal((await llamar('GET', '/streaming/eventos')).status, 423);
  });

  await t.test('un código del pool habilita streaming y queda guardado cuál fue', async () => {
    const r = await llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: TERCERO }, clave: '' });
    assert.equal(r.status, 200);
    assert.equal(r.json.streaming.habilitado, true);
    assert.equal((await llamar('GET', '/streaming/eventos')).status, 200);
    const f = await llamar('GET', '/sistema/fases', { clave: '' });
    assert.equal(f.json.streaming.habilitado, true);
    const fila = await ctx.pool.query("SELECT valor FROM configuracion WHERE clave = 'fase_streaming'");
    assert.equal(fila.rows[0].valor.codigo, 'T03');
  });

  await t.test('con streaming desbloqueado, ver no pide la clave y escribir sí', async () => {
    assert.equal((await llamar('GET', '/streaming/eventos', { clave: '' })).status, 200);
    assert.equal((await llamar('GET', '/streaming/estado', { clave: '' })).status, 200);
    for (const [metodo, ruta] of [['POST', '/streaming/fuente'], ['POST', '/streaming/exportar'], ['POST', '/streaming/eventos'],
      ['DELETE', '/streaming/eventos'], ['POST', '/streaming/reiniciar'], ['GET', '/streaming/kinesis']]) {
      const r = await llamar(metodo, ruta, { cuerpo: metodo === 'POST' ? {} : undefined, clave: '' });
      assert.equal(r.status, 401, `${metodo} ${ruta} sin clave`);
    }
    assert.equal((await llamar('POST', '/streaming/fuente', { cuerpo: {} })).status, 200, 'con la clave sí funciona');
  });

  await t.test('no se puede volver a bloquear y un segundo código no cambia nada', async () => {
    const r = await llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: 'basura' } });
    assert.equal(r.status, 200);
    assert.equal(r.json.streaming.habilitado, true);
  });
});

test('el estado de desbloqueo sobrevive a un reinicio de la aplicación', async (t) => {
  const ctx = await levantarApi({ sembrarDatos: false, desbloqueado: false });
  await ctx.llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: PRIMERO } });
  const { crearApp } = require('../src/app');
  const nueva = crearApp({ pool: ctx.pool, config: ctx.cfg, almacen: ctx.almacen, kinesis: ctx.kinesis, fuente: ctx.fuente, log: { info() {}, warn() {}, error() {}, log() {} } });
  const srv = await new Promise((res) => { const s = nueva.listen(0, '127.0.0.1', () => res(s)); });
  t.after(async () => { await new Promise((r) => srv.close(r)); await ctx.cerrar(); });
  const r = await fetch(`http://127.0.0.1:${srv.address().port}/api/streaming/eventos`, { headers: { 'x-api-key': CLAVE } });
  assert.equal(r.status, 200);
});

test('el código se acepta en minúsculas, con espacios y sin guiones', async (t) => {
  const ctx = await levantarApi({ sembrarDatos: false, desbloqueado: false });
  t.after(() => ctx.cerrar());
  const escrito = ` ${SEGUNDO.toLowerCase().replace(/-/g, ' ')} `;
  const r = await ctx.llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: escrito }, clave: '' });
  assert.equal(r.status, 200, escrito);
  assert.equal((await ctx.llamar('GET', '/streaming/eventos')).status, 200);
});

test('los intentos con un código incorrecto están limitados por IP', async (t) => {
  const ctx = await levantarApi({ sembrarDatos: false, desbloqueado: false });
  t.after(() => ctx.cerrar());
  for (let i = 0; i < 10; i++) {
    assert.equal((await ctx.llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: CODIGO_AJENO }, clave: '' })).status, 403, `intento ${i + 1}`);
  }
  const r = await ctx.llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: PRIMERO }, clave: '' });
  assert.equal(r.status, 429);
  assert.match(r.json.error, /Demasiados intentos/);
  assert.equal((await ctx.llamar('GET', '/streaming/eventos')).status, 423, 'sigue bloqueado');
});

test('un desbloqueo correcto no queda frenado por intentos fallidos anteriores', async (t) => {
  const ctx = await levantarApi({ sembrarDatos: false, desbloqueado: false });
  t.after(() => ctx.cerrar());
  for (let i = 0; i < 3; i++) await ctx.llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: CODIGO_AJENO }, clave: '' });
  const r = await ctx.llamar('POST', '/sistema/desbloquear', { cuerpo: { codigo: PRIMERO }, clave: '' });
  assert.equal(r.status, 200);
});

test('cada código del pool es válido y se reconoce por su id', async () => {
  const cfg = configPrueba();
  for (const [i, c] of CODIGOS_PRUEBA.entries()) {
    assert.deepEqual(await verificarCodigo(c, cfg), { id: `T0${i + 1}` });
  }
});

test('sin codigos.json, o con el de otra plataforma, no se desbloquea nada', async () => {
  const cfg = configPrueba();
  const vacia = fs.mkdtempSync(path.join(os.tmpdir(), 'desbloqueo-'));
  await assert.rejects(verificarCodigo(PRIMERO, { ...cfg, codigosDesbloqueo: undefined, desbloqueoDir: vacia }), { status: 503 });
  const otra = cfg.plataforma === 'parcial' ? 'semanal' : 'parcial';
  await assert.rejects(verificarCodigo(PRIMERO, { ...cfg, codigosDesbloqueo: crearPoolCodigos(otra) }), { status: 503 });
});

test('el codigos.json de la plataforma trae solo hashes de un pool de 10 códigos', async () => {
  const ruta = path.join(CARPETA_REAL, 'codigos.json');
  const texto = fs.readFileSync(ruta, 'utf8');
  const pool = JSON.parse(texto);
  assert.equal(pool.plataforma, configPrueba().plataforma);
  assert.equal(pool.kdf.algoritmo, 'scrypt');
  assert.ok(pool.kdf.N >= 16384 && pool.kdf.largo === 32);
  assert.equal(pool.codigos.length, 10);
  assert.equal(new Set(pool.codigos.map((c) => c.id)).size, 10);
  assert.equal(new Set(pool.codigos.map((c) => c.sal)).size, 10, 'cada código tiene su propia sal');
  for (const c of pool.codigos) {
    assert.match(c.sal, /^[0-9a-f]{32}$/);
    assert.match(c.hash, /^[0-9a-f]{64}$/);
  }
  assert.ok(!/[A-Z0-9]{4}-[A-Z0-9]{4}-[A-Z0-9]{4}/.test(texto), 'el archivo no debe contener códigos en texto claro');
  // el archivo real se usa de punta a punta: un código ajeno se rechaza con el costo real de scrypt
  const cfg = { ...configPrueba(), codigosDesbloqueo: undefined, desbloqueoDir: CARPETA_REAL };
  await assert.rejects(verificarCodigo(CODIGO_AJENO, cfg), { status: 403 });
});
