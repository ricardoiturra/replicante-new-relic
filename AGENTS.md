# AGENTS.md

## Preferencias generales de codigo

- Preferir implementaciones standalone siempre que sea razonable.
- Evitar dependencias externas si Node.js o el runtime ya entregan una API nativa
  suficiente para resolver el problema.
- Si se agregan dependencias, justificar por que son necesarias.

## Organizacion de archivos

- Preferir `main.js` como archivo principal y punto de entrada del proyecto
  cuando haya un unico ejecutor razonable.
- Cada script `filename.js` debe tener un documento hermano `filename.md`.
  Ese documento debe describir funciones, procedimientos, flujos, relaciones
  internas y comandos consolidados del script. Por ejemplo, `main.js` debe tener
  `main.md`.
- Dejar valores hardcodeados, constantes, variables globales y definiciones
  principales al inicio del archivo.
- Evitar tener configuracion dispersa entre funciones.
- Mantener los archivos legibles de arriba hacia abajo:
  1. imports o requires;
  2. carga de configuracion;
  3. constantes y variables globales;
  4. funciones utilitarias;
  5. funciones de negocio;
  6. ejecucion principal.

## Configuracion

- Preferir configuracion externa en `config.json` antes que valores hardcodeados
  dentro del codigo.
- Si un valor queda hardcodeado por simplicidad, debe estar claramente visible al
  principio del archivo.
- Evitar secretos hardcodeados cuando el proyecto vaya a compartirse o versionarse.

## Logs y salida por consola

- Mantener la salida de consola limpia y enfocada en el estado actual.
- Preferir objetos JSON formateados hacia abajo antes que tablas anchas.
- Evitar logs de arranque, debug o configuracion salvo que sean necesarios para
  diagnosticar un problema.
- Si hay progreso de proceso, mostrar acumulados y porcentajes utiles.

## Ejecucion

- Preferir `node main.js` como comando principal de ejecucion cuando aplique.
- Preferir scripts que puedan ejecutarse directamente con `node archivo.js`.
- Mantener compatibilidad con un archivo de configuracion pasado por argumento
  cuando aplique.
- Validar sintaxis antes de cerrar cambios:

```bash
node --check archivo.js
```
