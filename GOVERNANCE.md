# Governance

k7 is one project. The control plane in this repository and k7d, the
runtime, are parts of it. This document says who decides, and how.

Design, review, and decisions happen in public GitHub issues and pull
requests. Private channels are for security embargoes and for reports
under the [Code of Conduct](CODE_OF_CONDUCT.md).

No employer owns the roadmap. A contribution is judged on its merits.

Failures stay loud. A decision and its reason are written down. A
missing owner, a missing approval, or a tie is reported. It is not
papered over with a default.

## Roles

| Role | Who | Can | Expected to |
| --- | --- | --- | --- |
| Contributor | Anyone who opens an issue or a pull request, or reviews one | Open issues and pull requests, review | Follow the [Code of Conduct](CODE_OF_CONDUCT.md) and sign commits, as [CONTRIBUTING.md](CONTRIBUTING.md) describes |
| Reviewer | A contributor named in [MAINTAINERS.md](MAINTAINERS.md) | Review in a named area | Review in that area |
| Maintainer | A person named in [MAINTAINERS.md](MAINTAINERS.md) | Merge, release, and vote | Review, triage, and take part in security response |

Bots and agents are not maintainers and are not reviewers. A
`Signed-off-by` trailer certifies the Developer Certificate of Origin
only when a person writes it: a maintainer listed in
[MAINTAINERS.md](MAINTAINERS.md), or a person using their GitHub
account. An agent or bot trailer does not certify. Pull requests land
by squash. The person who merges, after reviewing, puts their own
trailer on the squash commit.

The same maintainers are responsible for the control plane here and
for the k7d runtime. The daemon's tree is
[Katakate/k7d](https://github.com/Katakate/k7d). A change to the daemon
protocol, the on-disk snapshot format, or the runtime's security
boundary uses the rules below.

### Becoming a reviewer or a maintainer

1. A maintainer opens a pull request that adds the person to
   [MAINTAINERS.md](MAINTAINERS.md). The pull request links the work
   the nomination rests on.
2. The pull request stays open for seven days. If no maintainer
   objects, it merges. An objection becomes a vote.
3. The person confirms that they accept the role.

### Stepping down and removal

A maintainer who has been inactive for six months is moved to Emeritus
after a public ping and fourteen days with no reply. An emeritus
maintainer returns by nomination.

Removal for a Code of Conduct violation, or for abuse of access, is a
vote of two thirds of the other maintainers. A Code of Conduct case
goes through [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) first.

## Decisions

Ordinary changes use lazy consensus. The pull request merges when CI
is green and one maintainer has approved it.

While this file lists a single maintainer, that maintainer may merge
their own pull request. Once two maintainers are listed, the author
does not approve their own pull request.

These paths need a second maintainer's approval once a second
maintainer exists:

- `SECURITY.md`
- `internal/controller`
- `internal/nodeexec`
- `drivers/k7d`

When maintainers work for more than one employer, at least one
approval comes from outside the author's employer.

A vote is used when consensus fails, and for this document, the
license, maintainer membership, and a change of direction on the
[roadmap](ROADMAP.md). The vote stays open for seven days. It passes
with a majority of maintainers. A change to this document needs two
thirds, and stays open for fourteen days. Votes are recorded on the
issue or the pull request.

Once three or more maintainers are listed, the maintainers from any
one employer together hold at most half of the votes. If they would
hold more, their votes are scaled down to that share.

## Releases

Maintainers cut releases from public CI. Version numbers follow
semantic versioning. Before 1.0, a breaking change is called out in
the release notes with a migration note.

## Security

Maintainers are the security response team. Reports follow
[SECURITY.md](SECURITY.md). Embargoed work happens in a GitHub private
security advisory.

## Changes to this document

A pull request, open for at least fourteen days, and a vote of two
thirds of the maintainers.
