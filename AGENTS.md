# AGENTS.md

Instructions for anyone, human or AI agent, who changes metacpan-grep-builder. `CLAUDE.md` only
imports this file: add or change an instruction here, never in `CLAUDE.md`. How the project uses AI
is in [AI_POLICY.md](AI_POLICY.md); how to report a vulnerability is in [SECURITY.md](SECURITY.md).

## What is this project

The scripts that build the extracted CPAN behind [grep.metacpan.org](https://grep.metacpan.org): they
read the CPAN package index, download the latest tarball of every distribution from a CPAN mirror,
unpack it, and lay it out as one directory per distribution.

## The repositories that work together

| Repository | Role |
|---|---|
| [metacpan-grep-builder](https://github.com/metacpan/metacpan-grep-builder) | this repository: builds the extract |
| [metacpan-cpan-extracted](https://github.com/metacpan/metacpan-cpan-extracted) | the extract (~20 GB), refreshed daily ("Update for <date>" commits) |
| [metacpan-cpan-extracted-lite](https://github.com/metacpan/metacpan-cpan-extracted-lite) | a small frozen extract for development and CI |
| [metacpan-grep-front-end](https://github.com/metacpan/metacpan-grep-front-end) | the web application that runs `git grep` over the extract |

The layout this repository writes is the contract with the front-end: change it only together with
the front-end.

## Layout it produces

```
<base_path>/
├── 02packages.details.txt      # the CPAN package index, downloaded once
├── tar_cache/                  # downloaded tarballs, one file per author path
├── distros/<letter>/<Distro>/  # the unpacked latest release of each distribution
├── distro_meta/<letter>/<Distro>.yml  # distro, version, author_path of what is unpacked
│   └── parsed.txt              # author paths already processed
└── tmp/                        # scratch space for one extraction
```

`<letter>` is the first character of the distribution name. A file over 5 MB is replaced by a short
notice (`sqlite3.c` is kept).

## Scripts

| Script | What it does |
|---|---|
| `initial_checkout.pl <base_path> [-v] [-c]` | downloads every tarball named in `02packages.details.txt` (20 in parallel, `wget`), then unpacks each one whose version is newer than the stored one. `-v` re-validates cached `.tar.gz` files; `-c` stops after the download stage. |
| `parse_for_versions.pl` | prototype: reads a local `02packages.details.txt` and prints the latest file per distribution. |

Requirements: Perl 5 with `CPAN::DistnameInfo`, `CPAN::Meta::YAML` and `version`; `wget`, `tar`,
`unzip`, `find` and `mv` on the host. The scripts use `#!/perl/bin/perl`; run them with
`perl <script>` elsewhere.

## Security rules

Every tarball comes from a third-party CPAN author, so its file names, paths and metadata are
untrusted input.

- Never put a value from a tarball, its metadata or the package index into a shell string
  (backticks, a one-argument `system`, `exec` of a string). Use the list form of `system`/`exec`, or
  Perl (`File::Path`, `File::Copy`, `rename`).
- Validate a distribution name before using it as a path: no `/`, no `..`, no leading `.`.
- Unpack into a fresh directory and refuse archive entries with an absolute path or `..`.
- Download over HTTPS from a CPAN mirror.
- Report a vulnerability privately as [SECURITY.md](SECURITY.md) says, never in a public issue or
  pull request.

## Conventions

- **Style**: `perltidy` and `perlcritic` on the files you change; `use strict; use warnings;`.
- **Tests**: a change carries a test (`prove`) that fails before it, using a temporary directory and
  a hand-made tarball as fixture.
- **Commits**: Conventional Commits, `type(scope): summary` with a lowercase summary.
- **Language**: every file, comment, commit message and pull request in English.
- **Secrets**: never commit a token, a key or a password.

## Code quality

- Keep it simple: the smallest change that solves the problem.
- One reason to change per sub; a comment says what the code does now, in three lines at most.
- No dead code: delete it, git keeps it.
- Fail loudly: `die` with the file and the reason, never continue on a half-written distribution.

## Status

The scripts date from 2017 and have no test suite yet. CI (`.github/workflows/ci.yml`) compiles
every script (`perl -c`), runs `perlcritic --severity 5 --theme core`, checks the PR title
(Conventional Commits, lowercase subject) and scans for secrets.
