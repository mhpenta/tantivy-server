# Security

## Reporting a vulnerability

Please do not open a public issue. Use **Report a vulnerability** on the repository's **Security** tab to send a private report. Include the version or commit, relevant configuration with secrets removed, and steps to reproduce.

Only the latest release receives security fixes.

## Deployment notes

- Authentication is off by default, and the server listens only on `127.0.0.1`. Enable `auth` before binding to any other address.
- Every API key has full access to all indexes. There are no per-index or read-only keys.
- The server does not terminate TLS. Use a reverse proxy on untrusted networks.
- With authentication off, any process that can reach the server can read and delete data. By default, browsers block cross-origin reads, but web pages may still be able to send some write requests. Enable `auth` to restrict access.
