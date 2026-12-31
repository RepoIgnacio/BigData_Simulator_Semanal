# unlockingStreaming: códigos que desbloquean streaming

Carpeta de la plataforma **semanal** (caso Cordillera Retail). Los estudiantes no la usan.

## Cómo funciona
- Al levantar el entorno, el estudiante ve solo **batch**. Streaming aparece con un candado.
- Cuando corresponde, el docente le entrega un **código de desbloqueo** al curso. El estudiante lo escribe en la página de streaming y queda habilitado para siempre. No necesita la clave de acceso para entrar: esa solo se le pide después, cuando crea, edita, elimina o exporta datos.
- Hay un **pool fijo de 10 códigos** para esta plataforma. Cualquiera de ellos desbloquea cualquier instancia. Un código de la plataforma parcial no funciona aquí.
- Los códigos tienen 12 caracteres (`XXXX-XXXX-XXXX`). No importan las mayúsculas, los espacios ni los guiones.

## Qué hay en esta carpeta
| Archivo | Contenido |
|---|---|
| `codigos.json` | Los **hashes** de los 10 códigos (scrypt, con una sal distinta por código). Con ellos la aplicación puede comprobar un código, pero no recuperarlo ni fabricar otro |
| `README.md` | Este archivo |

**Los códigos no están en el repositorio.** Los tienen solo los docentes, en el archivo `Codigos_Desbloqueo_Streaming_Docentes.md`, que se encuentra en SharePoint (carpeta de docentes).

## Límites
Es un bloqueo pedagógico, que ordena el avance del curso. No es una barrera de seguridad total: cada estudiante es dueño de su instancia y tiene acceso a ella.
