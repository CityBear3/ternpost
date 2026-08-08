# Ternpost Documentation and Repository Publication Plan

## Goal

Establish **Ternpost** as the public project name, make English the canonical
repository language, retain Japanese documents as reference translations, add
the approved open-source licensing and repository metadata, and prepare the
existing documentation branch for publication as `CityBear3/ternpost`.

This plan changes documentation, naming, and repository metadata only. It does
not implement the Rust prototype or alter the approved notification
architecture.

## Baseline

- Working directory: `/Users/sakumatomoya/workspace/notify-system`
- Branch: `docs/notification-prototype-design`
- Planning base: `b7ee65bfdff70bff9fd966e270b3a5b394283734`
- Base branch: `main` at `b698aa8`
- Observed status: clean before this plan was created
- Observed remote state: no Git remote configured
- Existing artifacts:
  - Japanese repository guidance in `AGENTS.md`
  - Japanese requirements in
    `docs/requirements/notification-system.ja.md`
  - Japanese Design Doc in
    `docs/design-doc/local-prototype.ja.md`
  - Japanese-first documentation index in `docs/README.md`
- No Cargo workspace or production code exists yet, so there is no executable
  behavior or test suite to migrate.

## Architecture summary

The approved Design Doc describes a local-only, self-hosted notification
prototype with a unary gRPC boundary, Rust Core/Ports/Adapters, ScyllaDB as the
event source of record, RabbitMQ for dispatch and result queues, Redis for the
24-hour synchronous idempotency guard, PostgreSQL for recipient configuration,
and an application-owned retry scheduler. English documentation must preserve
those decisions exactly.

The approved rename applies consistently to user-visible and public technical
identifiers:

- Project: `Ternpost`
- Repository and CLI base: `ternpost`
- First-party crate prefix: `ternpost-*`
- Protobuf package: `ternpost.v1`
- Webhook headers: `X-Ternpost-*`
- `google.rpc.ErrorInfo.domain`: `ternpost`

Generic domain identifiers such as `notification_id`, `delivery_id`,
`Notification`, and `Delivery` remain unchanged.

## Fixed decisions

- English is the canonical project language.
- Canonical English documents use unsuffixed filenames:
  - `docs/requirements/notification-system.md`
  - `docs/design-doc/local-prototype.md`
- Japanese documents remain at their current `.ja.md` paths as reference
  translations and link to the English canonical documents.
- `AGENTS.md`, `README.md`, and `docs/README.md` are English only.
- The project is dual-licensed under `MIT OR Apache-2.0`.
- Copyright attribution is `Copyright (c) 2026 CityBear3`.
- Runtime Rust dependencies are permissive by default. GPL and AGPL
  dependencies require an explicit design and licensing decision; LGPL, MPL,
  and EPL dependencies are evaluated case by case. External services are
  evaluated separately. A `cargo-deny` allowlist is deferred until dependencies
  exist.
- First-party crates remain `publish = false`; publishing crates to crates.io is
  not part of this work.
- The intended GitHub repository is public `CityBear3/ternpost`.
- The current feature branch is pushed and proposed to `main` through a pull
  request; it is not merged automatically.

## Non-goals

- Implementing or scaffolding the Cargo workspace
- Adding Docker Compose, CI, release automation, or dependency checks
- Changing architecture, state transitions, retry semantics, schemas, or error
  behavior beyond the approved Ternpost identifier rename
- Publishing crates, container images, releases, or packages
- Designing or generating the tern-with-letter logo
- Registering a domain or performing legal trademark clearance
- Deleting the Japanese reference documents
- Merging the publication pull request

## Review context

The artifacts are canonical architecture and behavioral documentation for
future Ternpost contributors and adopters, plus repository-level guidance and
license metadata consumed by contributors and GitHub. Markdown and Mermaid are
interpreted as documentation; no production code executes in this change.

Material quality characteristics are semantic fidelity between the approved
Japanese source and the canonical English documents, complete and coherent
Ternpost naming, valid local links, accurate prototype-status claims, exact
license terms, and unambiguous guidance about which language is canonical.
Realistic material failures are silently changing an API or reliability
contract during translation, leaving mixed public namespaces, linking adopters
to the non-canonical document, presenting an unimplemented prototype as working
software, or publishing inconsistent license terms.

The Japanese documents being reference translations is an approved trade-off,
not a defect. Natural wording differences between languages are acceptable when
the technical meaning is unchanged. The lack of source code, automated runtime
tests, CI, logo assets, and production deployment guidance is inapplicable to
this documentation-publication task and is not by itself a finding.

## Review policy

- **Mode and rationale:** `adaptive`. The work has no executable behavior, but
  canonical-language migration and public API identifier renaming create
  semantic and contract-drift risks that need independent review.
- **Risk surfaces:** translation fidelity; public gRPC, webhook, and error
  identifiers; crate naming; canonical/reference links; prototype status;
  dual-license wording; accidental architecture expansion.
- **Per-task gate:** one independent `spec-reviewer` checks the task against this
  plan and approved decisions, followed by one independent
  `code-quality-reviewer` checking clarity, consistency, maintainability, and
  link quality. Reviewers are read-only.
- **Final required reviewers and reasons:**
  - `code-reviewer` checks the complete published documentation set for concrete
    correctness and consistency defects.
  - `scope-reviewer` checks that translation and branding did not introduce
    unapproved architecture or unrelated repository work.
  - `adversarial-api-reviewer` checks for mixed, misleading, or misuse-prone
    public identifiers and error contracts.
  - `adversarial-integrator` deduplicates and normalizes the adversarial findings
    because an adversarial reviewer is required.
- **Final conditional reviewers:** `design-alignment-reviewer` is added only if
  implementation or scaffolding files appear in the diff, because those would
  need comparison with the Design Doc. `adversarial-robustness-reviewer` is
  added only if executable scripts or configuration with reachable failure
  behavior are introduced.
- **Explicitly skipped perspectives:** test-coverage and adversarial-tests are
  skipped because no behavior or tests change; performance is skipped because
  no runtime path is implemented; architecture review is skipped because this
  work must preserve rather than redesign the already approved architecture.
- **Residual risk:** name and repository availability checks are point-in-time
  checks, and this workflow is not legal trademark clearance. English/Japanese
  wording can never be mechanically proven identical, so independent semantic
  review remains required.
- **Capacity and deterministic queue order:** at most six total threads,
  including the lead and one writer. For each task, queue the specification
  reviewer before the quality reviewer. At the final gate, run standard
  reviewers before the adversarial API reviewer and then the adversarial
  integrator. Never allow more than one writer in the shared worktree.
- **Acceptance threshold:** retain a finding only when it applies to these
  artifacts and consumers, cites an approved requirement, identifies concrete
  reachable evidence, states a material consequence, and proposes a
  proportionate correction. Preference-only wording changes, optional polish,
  speculative future concerns, and objections to approved decisions without new
  evidence are not findings. A new architecture or public-contract mechanism is
  escalated unless required to correct a proven in-scope violation.

## Task 1: Create the canonical English requirements

### Purpose and discipline

Create a faithful English behavioral specification and mark the Japanese file
as a reference translation. This is a content migration, not a behavior change;
translate section by section and preserve every requirement, number, constraint,
goal, and non-goal.

### Files

- Create: `docs/requirements/notification-system.md`
- Modify: `docs/requirements/notification-system.ja.md`
- Include this approved plan in the first task commit:
  `docs/plans/2026-08-08-ternpost-publication.md`

### Steps

1. Translate the Japanese requirements into concise technical English without
   adding implementation decisions.
2. Title the canonical document as the Ternpost notification system behavioral
   specification.
3. Add reciprocal notices: the English file is canonical, and the Japanese file
   is a reference translation whose English counterpart controls on conflict.
4. Preserve the existing structure, numbered requirements, quantitative quality
   targets, and explicit distinction between requirements and Design Doc
   decisions.

### Verification

Run:

```sh
git diff --check
test -f docs/requirements/notification-system.md
rg -n '^# Ternpost|canonical English|reference translation' docs/requirements/notification-system.md docs/requirements/notification-system.ja.md
rg -c '^#{1,6} ' docs/requirements/notification-system.md docs/requirements/notification-system.ja.md
```

Expected results: no whitespace errors; both files exist and identify the
canonical/reference relationship; both files contain the same number and order
of semantic sections. The heading-count output is reviewed rather than accepted
as a substitute for semantic review.

### Commit

- Scope: only the two requirements documents and this plan
- Message: `docs: add canonical English requirements`

## Task 2: Create the canonical English Design Doc and apply Ternpost identifiers

### Purpose and discipline

Create the canonical English Design Doc while preserving the approved
architecture, API, state machine, reliability boundaries, and deferred work.
Apply only the explicitly approved Ternpost public-identifier rename. This is a
content migration with a controlled contract rename, not an architecture change.

### Files

- Create: `docs/design-doc/local-prototype.md`
- Modify: `docs/design-doc/local-prototype.ja.md`

### Steps

1. Translate the Design Doc section by section, preserving all tables, Mermaid
   diagram types and relationships, formulas, states, error codes, test claims,
   alternatives, and deferred decisions.
2. Set the English document status to approved for prototype implementation and
   apply the corresponding status to the Japanese reference.
3. Link the English Design Doc to the canonical English requirements; add
   reciprocal canonical/reference notices to both language files.
4. Replace visible `Notify System` branding with `Ternpost` in both languages.
5. Replace only the approved public identifiers:
   `notify.v1` to `ternpost.v1`, `X-Notify-*` to `X-Ternpost-*`, and
   `ErrorInfo.domain = notify-system` to `ternpost`.
6. Keep generic domain vocabulary and the approved architecture unchanged.

### Verification

Run:

```sh
git diff --check
test -f docs/design-doc/local-prototype.md
rg -n 'ternpost\.v1|X-Ternpost-|domain.*ternpost' docs/design-doc/local-prototype.md docs/design-doc/local-prototype.ja.md
rg -n 'notify\.v1|X-Notify-|domain.*notify-system' docs/design-doc/local-prototype.md docs/design-doc/local-prototype.ja.md
rg -c '^```mermaid$' docs/design-doc/local-prototype.md docs/design-doc/local-prototype.ja.md
rg -c '^#{1,6} ' docs/design-doc/local-prototype.md docs/design-doc/local-prototype.ja.md
```

Expected results: no whitespace errors; the new identifiers appear in both
documents; the legacy public identifiers produce no matches and therefore an
`rg` exit status of 1; Mermaid-block and heading counts match between the two
language versions. Review still compares the technical meaning rather than
relying only on counts.

### Commit

- Scope: only the two Design Doc files
- Message: `docs: add canonical English design document`

## Task 3: Establish English repository guidance and OSS metadata

### Purpose and discipline

Make the repository understandable and correctly licensed at first public view.
This is a documentation and configuration migration with no runtime behavior.
Preserve every approved development rule while translating `AGENTS.md` and
renaming the planned crates.

### Files

- Modify: `AGENTS.md`
- Create: `README.md`
- Modify: `docs/README.md`
- Create: `LICENSE-MIT`
- Create: `LICENSE-APACHE`

### Steps

1. Translate `AGENTS.md` fully into English without weakening its dependency,
   error, async, unsafe, testing, security, or observability rules.
2. Change the planned first-party crate names and examples from `notify-*` to
   `ternpost-*`; keep every package `publish = false`.
3. Add the approved dependency-license policy and identify the project license
   as `MIT OR Apache-2.0`.
4. Rewrite `docs/README.md` as an English index that labels English documents
   canonical and Japanese documents reference translations.
5. Add a root English `README.md` describing Ternpost, its design-first and
   local-prototype status, intended users, architecture at a high level,
   documentation links, non-production status, and dual license. Do not claim
   that runnable software already exists.
6. Add the standard Apache License 2.0 text from Apache and the standard MIT text
   with `Copyright (c) 2026 CityBear3`. Link both license files from the README.

### Verification

Run:

```sh
git diff --check
test -f README.md
test -f LICENSE-MIT
test -f LICENSE-APACHE
rg -n 'Ternpost|design-first|local prototype|MIT OR Apache-2.0' README.md AGENTS.md docs/README.md
rg -n 'ternpost-(core|ports|application|proto|api-grpc|adapter-|runtime)' AGENTS.md
rg -n 'notify-(core|ports|application|proto|api-grpc|adapter-|runtime)' AGENTS.md
rg -n 'Copyright \(c\) 2026 CityBear3' LICENSE-MIT
rg -n 'Apache License|Version 2\.0' LICENSE-APACHE
```

Expected results: required files exist; Ternpost and licensing language is
present; planned `ternpost-*` crates are documented; legacy `notify-*` crate
names produce no matches and therefore an `rg` exit status of 1; both license
files contain the approved standard terms.

### Commit

- Scope: `AGENTS.md`, `README.md`, `docs/README.md`, `LICENSE-MIT`, and
  `LICENSE-APACHE`
- Message: `docs: prepare Ternpost for open source publication`

## Task 4: Verify and review the complete publication branch

### Purpose and discipline

Prove that the exact branch head is internally consistent and ready for public
review before any external write. This task is read-only except for bounded
corrections routed through the approved workflow; any correction receives fresh
verification and review.

### Files

- No planned file changes
- Review all files changed in `main...HEAD`

### Verification

Run from a clean worktree:

```sh
git status --short
git diff --check main...HEAD
git diff --name-status main...HEAD
rg -n 'notify\.v1|X-Notify-|domain.*notify-system' docs/design-doc/local-prototype.md docs/design-doc/local-prototype.ja.md
rg -n 'notify-(core|ports|application|proto|api-grpc|adapter-|runtime)' AGENTS.md
rg -n 'ternpost\.v1|X-Ternpost-|domain.*ternpost' docs/design-doc/local-prototype.md docs/design-doc/local-prototype.ja.md
rg -n '\]\((\./|\.\./)' README.md docs/README.md docs/requirements/notification-system.md docs/requirements/notification-system.ja.md docs/design-doc/local-prototype.md docs/design-doc/local-prototype.ja.md
```

Expected results: status is clean; the range has no whitespace errors; the
changed-file set is limited to the approved documentation, plan, and license
files; legacy public identifiers produce no matches; Ternpost identifiers do;
every relative Markdown link resolves during manual link-target inspection.
There is no Cargo command to run because the baseline contains no Cargo
workspace.

Apply the approved Review policy to this exact unchanged head. If a finding is
classified `Fix`, make only the proportionate in-scope correction, commit it,
and rerun the entire verification and final review. Stop for any `Escalate`,
blocked reviewer, plan deviation, or surviving finding.

### Commit

No commit is expected. A correction commit must be narrowly named for the
verified defect it fixes.

## Task 5: Publish the repository and open the documentation pull request

### Purpose and discipline

Create the approved public GitHub repository only after the exact local head
passes verification and review. This task changes external state and therefore
remains an explicit publication gate even after plan approval.

### Preconditions

1. Obtain the user's final publication confirmation through `finish-branch`.
2. Confirm `gh auth status -h github.com` succeeds for `CityBear3`. The observed
   token was previously invalid, so authentication may need to be repaired by
   the user before this task can proceed.
3. Recheck that `CityBear3/ternpost` does not exist and that `cargo search
   ternpost --limit 5` still returns no crate. This is an availability check, not
   trademark clearance.
4. Confirm there is still no unexpected remote and the worktree is clean.

### Publication steps

Run sequentially after the gate:

```sh
gh auth status -h github.com
gh repo view CityBear3/ternpost
cargo search ternpost --limit 5
git remote -v
gh repo create CityBear3/ternpost --public --source=. --remote=origin
git push -u origin main
git push -u origin docs/notification-prototype-design
gh pr create --base main --head docs/notification-prototype-design --title "docs: define the Ternpost notification prototype" --body-file /tmp/ternpost-pr-body.md
```

Before `gh pr create`, generate the PR body from the verified branch diff using
the repository publication workflow; do not add a permanent body file to the
repository unless a repository template is approved. `gh repo view` is expected
to report that the repository is absent before creation; if it exists, stop and
inspect ownership and contents instead of overwriting or reusing it silently.

### Post-publication verification

Run:

```sh
git remote get-url origin
gh repo view CityBear3/ternpost --json nameWithOwner,visibility,url,defaultBranchRef
gh pr view --json number,title,url,baseRefName,headRefName,state
git status --short --branch
```

Expected results: `origin` targets `CityBear3/ternpost`; visibility is `PUBLIC`;
the default branch is `main`; the pull request is open from
`docs/notification-prototype-design` to `main`; the worktree remains clean. Do
not merge the pull request, publish a release, or publish crates.

### Commit

No local commit is expected from publication.

## Final completion criteria

The work is complete only when Tasks 1-4 are committed and accepted for the
current head, fresh verification passes, the complete Review policy reports no
surviving finding, and either:

- Task 5 is completed with the public repository and pull request URLs reported;
  or
- publication is explicitly left pending because the user withholds the final
  gate or GitHub authentication remains unavailable.
