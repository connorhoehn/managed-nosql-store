# CI/CD Pipeline Proposal — Operator Review

> Task 1731. GitHub Actions workflow proposed for operator to commit.  
> Produced 2026-05-06 after completing Phase 5 (DDB wire protocol) + Phase 6 (E2E tests + Docker image).

---

## Summary

**What:** GitHub Actions workflow for build/test/release automation  
**Where:** Proposed at `.planning/ci/github-actions-proposal.yml` → operator to commit to `.github/workflows/ci.yml`  
**Why now:** Docker image + E2E tests are ready; consumers (websocket-gateway) are migrating; need automated image publishing + semver releases

---

## Workflow Overview

### Triggers

- **Push to main:** Run tests + build Docker image → push to `ghcr.io/connorhoehn/managed-nosql-store:latest`
- **Pull requests:** Run tests only (no Docker push)
- **Tags (v*):** Run tests + build Docker image + create GitHub Release

### Jobs

1. **test** (matrix: Node 20, 22)
   - Type check (`npm run typecheck`)
   - Unit tests (`npm test`)
   - Build (`npm run build`)
   - ~2 min wall time

2. **docker-build** (depends on test)
   - Build Docker image
   - Push to GitHub Container Registry (ghcr.io)
   - Tags: `latest` (main), `vX.Y.Z` (semver), `main-<sha>` (per-commit)
   - Uses Docker buildx + layer caching for speed
   - ~3 min wall time

3. **release** (only on `v*` tags)
   - Create GitHub Release with auto-generated notes
   - Includes Docker image pull command
   - Links to changelog
   - ~30 sec wall time

**Total CI time:** ~5 min for main push, ~2 min for PR

---

## Acceptance Criteria (per task 1731)

- ✅ Proposed YAML in `.planning/ci/github-actions-proposal.yml`
- ✅ README updated with:
  - Docker image usage instructions
  - CI/CD deployment section
  - Tags + versioning strategy
- ⏳ Operator commits to `.github/workflows/ci.yml` and enables GitHub Actions

---

## Pre-commit Checklist for Operator

Before committing the proposed workflow to `.github/workflows/ci.yml`, verify:

1. **GitHub Container Registry permissions:**
   - Repo settings → Actions → General → Workflow permissions → Read and write permissions (enabled)
   - This allows the workflow to push Docker images to ghcr.io

2. **Secrets:**
   - No manual secrets needed — workflow uses `${{ secrets.GITHUB_TOKEN }}` (auto-provided)

3. **Branch protection (optional but recommended):**
   - Require status checks to pass before merging to main
   - Require `test (20)` and `test (22)` to be green

4. **First run:**
   - After committing, push a test commit to main to verify the workflow runs
   - Check Actions tab for job status
   - Verify Docker image appears at `ghcr.io/connorhoehn/managed-nosql-store:latest`

5. **First release:**
   - Create a `v0.1.0` tag: `git tag v0.1.0 && git push origin v0.1.0`
   - Verify GitHub Release is created with Docker image instructions

---

## Deployment Strategy

### Semver Tagging

Propose this versioning scheme:

- **v0.x.y** — Pre-1.0 releases (Phase 5-7)
  - v0.1.0 — Phase 5 complete (DDB wire protocol + compat tests)
  - v0.2.0 — Phase 6 complete (E2E tests + benchmarks)
  - v0.3.0 — Phase 7 complete (all consumers migrated)
  - v1.0.0 — Phase 8 complete (production-ready)

- **v1.x.y** — Stable releases
  - Major (1.x.0) — Breaking API changes
  - Minor (1.0.x) — New features (backward-compatible)
  - Patch (1.0.0) — Bug fixes only

### Image Tags

Consumers can pin to:

- `latest` — bleeding edge (main branch)
- `v0.1` — minor version track (gets 0.1.1, 0.1.2, etc.)
- `v0.1.0` — exact version (immutable)
- `main-abc123` — specific commit (for bisecting regressions)

**Recommendation for consumers:**

- **Local dev:** Use `latest` (docker-compose)
- **Staging:** Use `v0.1` (minor track, gets patches automatically)
- **Production:** Use `v0.1.0` (exact version, manual upgrades only)

---

## Alternatives Considered

### Docker Registry

- ✅ **GitHub Container Registry (ghcr.io)** — chosen for convenience (same GitHub org, free, integrated auth)
- ❌ Docker Hub — requires separate account + rate limits on free tier
- ❌ Self-hosted — overkill for now

### CI Platform

- ✅ **GitHub Actions** — chosen for tight GitHub integration, free for public repos, fast runners
- ❌ CircleCI / Travis — requires separate service
- ❌ Self-hosted runners — not needed yet

---

## Next Steps After CI Lands

1. **Tag v0.1.0:**
   - Commit: `2bf06e0` (E2E test harness + Docker image)
   - Trigger release workflow
   - Update migration playbooks to reference `v0.1.0` instead of `latest`

2. **Update consumer repos:**
   - websocket-gateway: Already using `latest` (handoff #325 complete)
   - videonowandlater: File handoff after v0.1.0 is released
   - vnl-ads: File handoff after v0.1.0 is released

3. **Monitor first release:**
   - Check Docker image size (should be ~100-150 MB)
   - Verify image runs on Linux x64 + arm64 (GitHub Actions default)
   - Test pull from ghcr.io on a clean machine

---

## Rollback Plan

If the CI workflow causes issues:

1. Delete `.github/workflows/ci.yml`
2. Manually build + push Docker images:
   ```bash
   docker build -t ghcr.io/connorhoehn/managed-nosql-store:latest .
   docker login ghcr.io -u <username>
   docker push ghcr.io/connorhoehn/managed-nosql-store:latest
   ```

No risk to existing consumers — they're already using manually-pushed images (or `latest` tag which won't change).

---

## Cost Estimate

**GitHub Actions usage (public repo):**

- Free tier: Unlimited minutes for public repos
- Runner: ubuntu-latest (2-core, 7 GB RAM)
- Estimated usage:
  - ~5 builds/day (main pushes + PRs) × 5 min/build = 25 min/day
  - ~1 release/week × 5 min = 5 min/week
  - **Total: ~200 min/month** (well within free tier)

**GitHub Container Registry:**

- Free tier: Unlimited public images
- Storage: ~500 MB/image × 10 tags retained = 5 GB (free tier is 500 MB per *user*, so may need cleanup policy)
- **Action required:** Set up GHCR cleanup policy to delete old `main-<sha>` tags (keep latest 20)

**Total cost:** $0/month (public repo + free tiers)

---

## Appendix: Proposed Workflow YAML

See `.planning/ci/github-actions-proposal.yml` for the full workflow.

Key features:

- Matrix build (Node 20, 22) for compatibility testing
- Docker buildx + layer caching for fast builds (~2 min incremental)
- Semver tagging via `docker/metadata-action`
- Auto-generated release notes
- No manual secrets (uses `GITHUB_TOKEN`)

---

## Sign-Off

**Proposed by:** managed-nosql-store agent  
**Date:** 2026-05-06  
**Status:** Ready for operator review + commit

**Acceptance:** Operator commits proposed YAML to `.github/workflows/ci.yml` and verifies first run.
