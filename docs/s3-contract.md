# Contrato de extracción BMW a S3

`bmw-reader` solo descarga payloads de BMW Aftersales y los almacena en S3. No conecta a SQL, no transforma los tiempos a tablas de negocio y no genera informes.

## Layout preservado

El prefijo relativo sigue siendo:

```text
{group}/{manufacturer}/labour/{series}/{family}/{YYYYMMDD}/{typekey}/
  {typekey}_catalog.json
  {typekey}_awSheetOIDsAndGroups.json
  {typekey}_completed.json
  {hg}/{typekey}_{hg}.json
  {hg}/{oid}_inklusivpositionen.json
  {hg}/{oid}_umfassttexte.json
```

`S3_PREFIX`, cuando se configura, se antepone a esas claves. Series como `7'` se normalizan a `7`, como antes. No se cambian las formas JSON del fabricante.

`bmw-transformer` consume los objetos directamente desde S3 y usa la presencia de `{typekey}_completed.json` para identificar extracciones completas. No comparte cola ni claves Redis con el reader.

## Significado de cada objeto

- `{typekey}_catalog.json`: respuesta original de `/catalog`.
- `{hg}/{typekey}_{hg}.json`: respuesta original de flat rates para el HG.
- `{typekey}_awSheetOIDsAndGroups.json`: índice derivado `OID → groups`; no sustituye el payload de BMW.
- `{hg}/{oid}_inklusivpositionen.json` y `{hg}/{oid}_umfassttexte.json`: respuestas crudas no vacías para ese OID y HG. Un 404/array vacío no crea objeto. `{typekey}_completed.json` nunca se escribe con 0 grupos o 0 awSheetOIDs.
- `{typekey}_completed.json`: marker compacto que se escribe después de completar todos los OIDs y objetos. No se escribe en una extracción fallida o pausada. Un typekey sin OIDs puede completarse con counts en cero.

El marker `{typekey}_completed.json` usa el **manifest v2** de `@pablosla/core-reader` (`contract/manifest`). Se escribe el último y su presencia es la señal que consume el transformer; no basta que existan archivos parciales. Forma:

```json
{
  "schemaVersion": 2,
  "manufacturer": "BMW",
  "resource": "labour",
  "unit": "11EH",
  "path": "BMW/BMW/labour/7/G70/20261009/11EH",
  "date": "20261009",
  "requestId": "…",
  "axCode": "…",
  "edition": "…",
  "language": "en-GB",
  "dataVersion": null,
  "startedAt": "…", "completedAt": "…", "durationMs": 0,
  "files": [
    { "name": "001/11EH_001.json", "role": "hg", "unit": "001" },
    { "name": "001/{oid}_inklusivpositionen.json", "role": "inklusivPositionen", "unit": "{oid}" },
    { "name": "001/{oid}_umfassttexte.json", "role": "umfasstTexte", "unit": "{oid}" },
    { "name": "11EH_awSheetOIDsAndGroups.json", "role": "awSheetOIDsAndGroups" },
    { "name": "11EH_catalog.json", "role": "catalog" }
  ],
  "counts": { "hgs": 1, "awSheetOIDs": 1, "inklusivPositionenFiles": 1, "umfasstTexteFiles": 1, "files": 5 },
  "details": {
    "group": "BMW", "series": "7", "family": "G70", "model": "", "typekey": "11EH",
    "hgs": 1, "awSheetOIDs": 1, "inklusivPositionenFiles": 1, "umfasstTexteFiles": 1,
    "requests": [{ "requestId": "…", "axCode": null, "edition": null, "at": "…", "reused": false }]
  }
}
```

- `path` es la carpeta del typekey relativa a `S3_PREFIX`; `files[].name` es relativo a esa carpeta, tal como se almacenó (listado real de S3 al completar, ordenado y sin el propio marker). Un fichero no reconocido llevaría `role: "other"`.
- `axCode`, `edition` y `language` se omiten si no se conocen; `dataVersion` es `null` (BMW no lo informa).
- `details.hgs` y `details.awSheetOIDs` son recuentos (como en v1); `requests[]` es el historial de solicitudes que crearon (`reused: false`) o reutilizaron (`reused: true`) ese typekey.
- Los markers v1 ya almacenados siguen siendo válidos: el reader los acepta con `parseExtractionManifest` y, al reutilizar un typekey, los reescribe como v2 (conservando fechas, solicitud original, counts e historial, y listando los ficheros de la carpeta).

## Escritura, reanudación y limpieza

Los JSON de respuestas/manifiesto se escriben con formato legible; el marker se escribe compacto. Las respuestas del fabricante no se normalizan ni se eliminan campos. Los checkpoints de OID viven temporalmente en Redis y se limpian tras escribir el marker. Al reanudar, los archivos de catálogo/flat rates y los OIDs completados permiten continuar sin repetir trabajo ya persistido.

Un fallo o pausa conserva lo que ya se escribió, pero deja el prefijo sin marker. La cancelación puede borrar solo rutas incompletas reclamadas por esa solicitud y conserva typekeys que ya tengan marker. `deletePrefix` valida que el target corresponda a una ruta typekey BMW válida antes de borrar.

## API

Las rutas de negocio están bajo `/v1` y usan el contrato común de `@pablosla/core-reader`. La respuesta de estado enumera cada prefijo y marcador en `artifacts`; un prefijo no es descargable como un único archivo. La API permite descargar un marcador mediante `GET /v1/labours/{requestId}/download?artifact={typekey}_completed.json`.
