'use strict';
/**
 * Desbloqueo de streaming con un código que entrega el docente.
 *
 * El docente dispone de un pool de códigos (un archivo que solo él tiene). La aplicación no contiene los códigos: solo
 * su hash (scrypt con una sal propia por código) en unlockingStreaming/codigos.json. Puede comprobar un código, pero
 * no recuperarlo ni fabricar otros. Formato del código: XXXX-XXXX-XXXX (12 caracteres); no importan las mayúsculas,
 * los espacios ni los guiones. Cualquier código del pool de la plataforma desbloquea la instancia.
 */
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { promisify } = require('util');
const { AppError } = require('../errors');
const repos = require('./repos');

const scrypt = promisify(crypto.scrypt);
const CLAVE_FASE = 'fase_streaming';
const LARGO_CODIGO = 12;
const MENSAJES = {
  parcial: 'El parcial 3 (streaming) está bloqueado. Tu docente entregará el código cuando corresponda.',
  semanal: 'La actividad de streaming está bloqueada. Tu docente entregará el código cuando llegues a la experiencia 3.',
};
const mensajeBloqueado = (config) => MENSAJES[config.plataforma] || MENSAJES.semanal;

/** Deja el código en mayúsculas y sin espacios ni guiones. */
function normalizar(codigo) {
  return String(codigo === undefined || codigo === null ? '' : codigo).toUpperCase().replace(/[\s-]/g, '');
}

/** Pool de la plataforma: config.codigosDesbloqueo (objeto, para pruebas) o el archivo codigos.json de la carpeta. */
function cargarPool(config) {
  if (config.codigosDesbloqueo) return config.codigosDesbloqueo;
  try {
    return JSON.parse(fs.readFileSync(path.join(config.desbloqueoDir, 'codigos.json'), 'utf8'));
  } catch (_) {
    return null; // carpeta o archivo inexistente: no hay códigos registrados
  }
}

/** Valida el código y devuelve { id } del código del pool que coincide. Lanza AppError si no es válido. */
async function verificarCodigo(codigo, config) {
  const normal = normalizar(codigo);
  if (normal.length !== LARGO_CODIGO || !/^[A-Z0-9]+$/.test(normal)) {
    throw new AppError(400, 'El código no tiene el formato esperado (por ejemplo K7QF-M2XA-9TBD).');
  }
  const pool = cargarPool(config);
  if (!pool || pool.plataforma !== config.plataforma || !pool.kdf || !Array.isArray(pool.codigos) || !pool.codigos.length) {
    throw new AppError(503, 'Esta plataforma no tiene códigos de desbloqueo registrados. Avisa a tu docente.');
  }
  const { N, r, p, largo } = pool.kdf;
  for (const c of pool.codigos) {
    let hash;
    try {
      hash = await scrypt(normal, Buffer.from(c.sal, 'hex'), largo, { N, r, p, maxmem: 128 * 1024 * 1024 });
    } catch (_) {
      continue; // entrada mal formada: se ignora
    }
    const esperado = Buffer.from(String(c.hash), 'hex');
    if (hash.length === esperado.length && crypto.timingSafeEqual(hash, esperado)) return { id: c.id };
  }
  throw new AppError(403, 'El código no es válido.');
}

function crearFases({ pool, config, maxIntentos = 10, ventanaMs = 60000 }) {
  let habilitado = false; // una vez desbloqueado no vuelve a bloquearse
  const intentos = new Map(); // ip -> { n, hasta }: el desbloqueo no pide la clave de acceso, así que se limitan los intentos

  async function estado() {
    if (habilitado) return { habilitado: true };
    const guardado = await repos.leerConfig(pool, CLAVE_FASE, null);
    if (guardado) {
      habilitado = true;
      return { habilitado: true, desde: guardado.desde };
    }
    return { habilitado: false };
  }

  async function desbloquear(codigo, ip = 'desconocida') {
    const actual = await estado();
    if (actual.habilitado) return actual;
    const ahora = Date.now();
    const previo = intentos.get(ip);
    const vigente = previo && previo.hasta > ahora;
    const n = vigente ? previo.n + 1 : 1;
    intentos.set(ip, { n, hasta: vigente ? previo.hasta : ahora + ventanaMs });
    if (n > maxIntentos) throw new AppError(429, 'Demasiados intentos con un código incorrecto. Espera un minuto.');
    const { id } = await verificarCodigo(codigo, config);
    intentos.delete(ip);
    const registro = { desde: new Date().toISOString(), codigo: id };
    await repos.guardarConfig(pool, CLAVE_FASE, registro);
    habilitado = true;
    return { habilitado: true, desde: registro.desde };
  }

  /** Middleware: deja pasar solo si streaming está desbloqueado. */
  function requerirStreaming(req, res, next) {
    if (habilitado) return next();
    return estado().then((e) => (e.habilitado ? next() : next(new AppError(423, mensajeBloqueado(config))))).catch(next);
  }

  return { estado, desbloquear, requerirStreaming };
}

module.exports = { crearFases, verificarCodigo, normalizar, CLAVE_FASE };
