# Contributing to k7

This branch is k7 v1, the Go control plane. k7d is the runtime component of the same project. The 0.x Python tree lives on `main`.

This project uses the [Contributor Covenant, version 2.1](CODE_OF_CONDUCT.md).

## Developer Certificate of Origin

A `Signed-off-by` trailer certifies the [Developer Certificate of Origin](https://developercertificate.org/), version 1.1. It is a statement by a person that they have the right to submit the change. `git commit -s` adds the trailer for the identity in `git config`.

The trailer counts only when the email is one of these:

- an email in the maintainer table in [MAINTAINERS.md](MAINTAINERS.md)
- the no-reply address of a GitHub user account, `login@users.noreply.github.com` or `id+login@users.noreply.github.com`

A no-reply address containing `[bot]` does not count. Any other email does not count.

CI runs `hack/check-dco.sh` on pull requests and on pushes to `v1`. A pull request fails while no certifying trailer appears on its commits or in its description. A push to `v1` fails unless every new commit carries its own certifying trailer. Commits already on `v1` are not rewritten.

The project lands pull requests by squash. A merge commit on `v1` fails the check. The person who squash-merges writes their own `Signed-off-by` into the squash commit message after reviewing the pull request. That trailer is the certification that lands. A trailer that is neither of those is not that certification.

## Checks

```sh
make check
make test-e2e
```

`make check` runs lint, `go vet`, unit tests, `helm lint`, and `hack/loc.sh`. Do not commit with those failing. The kind test is `make test-e2e`.

Versions are pinned in `hack/versions.env`. Generated protobuf and CRDs are committed. Regenerate with `make generate` and review the diff.

## Scope

Send a pull request to the default branch. One pull request does one thing.

Errors stay loud. Do not add a default that hides a missing flag, a missing profile, or a driver the process cannot run.
