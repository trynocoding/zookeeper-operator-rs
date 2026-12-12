# Security Policy

This project is unreleased. Do not deploy it to production without an independent security review.

Report vulnerabilities privately to the repository maintainers rather than opening a public issue. Include the affected version, a reproduction, and the expected impact. The maintainers will acknowledge the report, coordinate a fix and release, and credit the reporter unless anonymity is requested.

The operator runs with UID/GID 65532, a read-only root filesystem, no privilege escalation, and a distroless/scratch runtime image. Changes that weaken these defaults require an explicit review.
