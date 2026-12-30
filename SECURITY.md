# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in **FluxEngine**, please avoid opening a public issue containing exploit details. Contact the repository maintainer privately via GitHub Security Advisories on `https://github.com/soumik-03/Flux-Engine/security/advisories`.

## Security Design Highlights

- **Memory safety**: Zero `.unwrap()` / `.expect()` in production paths (`src/`); strict error propagation via `AppError`.
- **Upload handling**: Multipart uploads stream directly to per-job disk directories; filesystem paths are never exposed in HTTP JSON responses.
- **PII protection**: Built-in `pii_redact` transform masks emails, **Luhn-checked** credit card numbers, phone numbers, and Indian PAN/Aadhaar patterns.
- **Webhook authenticity**: Completion/failure callbacks are signed with HMAC-SHA256 (`X-Flux-Signature: sha256=<hex>`).
- **Container hardening**: Production image runs as `nonroot` on `gcr.io/distroless/cc-debian12:nonroot`.
- **Rate limiting & auth**: Optional `X-API-Key` authentication with sliding-window per-key rate limiting (`--api-keys` / `API_KEYS`).
