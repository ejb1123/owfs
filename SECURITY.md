# Security policy

## Reporting a vulnerability

Please report security problems privately through GitHub: on the repository
page, open the **Security** tab and choose **Report a vulnerability**. Don't
open a public issue for a vulnerability.

Include the affected version or commit, the component (for example the
metadata API, the chunk-server data protocol, tenant isolation, TLS or
encryption at rest), and steps to reproduce.

## Scope

In scope: anything that lets a client read, write or delete data it isn't
authorized for (including across tenants), bypasses the cluster token or
tenant capabilities, weakens TLS or encryption at rest, or corrupts data
through a crafted request.

owfs is pre-1.0 and has had no external security review. The storage
network should be private, and TLS (`OWFS_TLS=on`) should be on wherever
untrusted hosts can reach it. The security model and its limits are in
[docs/design-security.md](docs/design-security.md) and
[docs/design-tenancy.md](docs/design-tenancy.md).
