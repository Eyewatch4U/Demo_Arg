# Demo_Arg

Captura automática de datos para el monitor **Sistema Financiero · Argentina**.

```
cron-job.org (cada 30 min) → GitHub Actions (capture_meltwater.py)
  → POST /ingest del worker demoarg → KV ARG_DATA · key latest_arg → /monitor-ar
```

## Repository secrets

`MELTWATER_URL` · `MELTWATER_PASSWORD` · `WORKER_INGEST_URL` (termina en `/ingest`) · `SYNC_TOKEN` (igual al del worker)

## cron-job.org

- **POST** `https://api.github.com/repos/Eyewatch4U/Demo_Arg/actions/workflows/meltwater.yml/dispatches`
- Headers: `Authorization: Bearer <PAT con Actions: Read and write>`, `Accept: application/vnd.github+json`, `Content-Type: application/json`
- Body: `{"ref":"main"}`
- Respuesta correcta: **204**

## Diagnóstico

| Síntoma | Causa |
|---|---|
| `FALTA el secret/env requerido` | Secret ausente o cargado como *Environment secret* |
| Worker 401 | `SYNC_TOKEN` distinto en GitHub y Cloudflare |
| Worker 422 | El reporte llegó sin datos; se conserva la última captura buena |
| Worker 403 | Cloudflare bloqueó el pedido |
| `No se obtuvo un .gz con datos` | El reporte no terminó de generarse, o link/contraseña incorrectos |

Si una corrida falla, el registro queda en `latest_failure/`.
