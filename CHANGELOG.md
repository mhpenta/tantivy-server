# Changelog

This project follows [Semantic Versioning](https://semver.org/). Until 1.0, minor versions may include breaking changes.

## Unreleased

Initial public release.

### Upgrade notes

- The default bind address changed from `0.0.0.0` to `127.0.0.1`. To accept remote connections, enable authentication and set `server.host` explicitly.
- An omitted or empty `cors.allowed_origins` now blocks cross-origin reads in browsers. List the origins that need access.
- Existing configuration files retain their explicit settings. If you copied an earlier example, review the bind address, replace the sample API key and check for a wildcard CORS origin.
- Blank optional settings still work. YAML booleans use `true` or `false`, and `<<` merge keys remain ignored. The loader rejects unquoted null entries in `auth.api_keys` and `cors.allowed_origins`.
- Check [existing aliases](docs/architecture.md#aliases-and-delete-by-query) for discarded filters before reading or deleting through them. Restart pagination if you have a shorter multi-index `search_after` cursor from an earlier build.
