# Security Policy

Please report vulnerabilities privately through GitHub Security Advisories
("Report a vulnerability" on the repository's Security tab). Do not open a
public issue for security problems.

Include a description of the issue, steps to reproduce and the affected
version. We will acknowledge the report and coordinate a fix and disclosure
with you.

## Verifying images

Images are published as `ghcr.io/staticwire/canens` and, with the same
digests, as `docker.io/staticwire/canens`. Every image index carries SLSA v1
build provenance and an SPDX SBOM as GitHub artifact attestations, and a
keyless cosign signature, all made by `.github/workflows/build-image.yml`
(SLSA Build Level 3). The attestations and signatures are stored next to the
GHCR image, so verify against GHCR and pin the digest you checked:

```sh
IMAGE=ghcr.io/staticwire/canens
DIGEST=$(docker buildx imagetools inspect "$IMAGE:edge" --format '{{json .Manifest.Digest}}' | tr -d '"')

gh attestation verify "oci://$IMAGE@$DIGEST" --repo staticwire/canens \
  --signer-workflow staticwire/canens/.github/workflows/build-image.yml \
  --deny-self-hosted-runners

cosign verify "$IMAGE@$DIGEST" \
  --certificate-identity-regexp '^https://github\.com/staticwire/canens/\.github/workflows/build-image\.yml@refs/(heads/main|tags/v.+)$' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Add `--source-ref refs/tags/vX.Y.Z` to `gh attestation verify` to require a
given release, and `--predicate-type https://spdx.dev/Document/v2.3` to check
the SBOM attestation. The bundled yt-dlp, FFmpeg and Deno come from the
[yt-dlp-docker](https://github.com/staticwire/yt-dlp-docker) image, whose
provenance is verified before its digest is pinned in `docker/yt-dlp.version`.
