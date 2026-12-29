#!/usr/bin/env bash
# Install the pinned tools from hack/versions.env into bin/.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck disable=SC1091
source "$root/hack/versions.env"
bin="$root/.tools"
mkdir -p "$bin"

download() {
  local url=$1 dest=$2 sha=$3
  if [[ -f "$dest" ]]; then
    echo "${sha}  ${dest}" | sha256sum -c - >/dev/null
    return
  fi
  tmp=$(mktemp)
  curl -fsSL -o "$tmp" "$url"
  echo "${sha}  ${tmp}" | sha256sum -c -
  mv "$tmp" "$dest"
}

if ! "$bin/go/bin/go" version 2>/dev/null | grep -q "go${GO_VERSION} "; then
  archive="$bin/go${GO_VERSION}.linux-amd64.tar.gz"
  download "https://go.dev/dl/go${GO_VERSION}.linux-amd64.tar.gz" "$archive" "$GO_TARBALL_SHA256"
  rm -rf "$bin/go"
  tar -C "$bin" -xzf "$archive"
fi

download \
  "https://github.com/kubernetes-sigs/controller-tools/releases/download/${CONTROLLER_GEN_VERSION}/controller-gen-linux-amd64" \
  "$bin/controller-gen" \
  "$CONTROLLER_GEN_SHA256"
chmod +x "$bin/controller-gen"

if ! "$bin/golangci-lint" version 2>/dev/null | grep -q "${GOLANGCI_LINT_VERSION}"; then
  archive="$bin/golangci-lint-${GOLANGCI_LINT_VERSION}.tar.gz"
  download \
    "https://github.com/golangci/golangci-lint/releases/download/v${GOLANGCI_LINT_VERSION}/golangci-lint-${GOLANGCI_LINT_VERSION}-linux-amd64.tar.gz" \
    "$archive" \
    "$GOLANGCI_LINT_SHA256"
  tar -C "$bin" -xzf "$archive" --strip-components=1 "golangci-lint-${GOLANGCI_LINT_VERSION}-linux-amd64/golangci-lint"
fi

if ! "$bin/protoc" --version 2>/dev/null | grep -q "libprotoc ${PROTOC_VERSION}"; then
  archive="$bin/protoc-${PROTOC_VERSION}.zip"
  download \
    "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-x86_64.zip" \
    "$archive" \
    "$PROTOC_SHA256"
  rm -rf "$bin/protoc-dist"
  mkdir -p "$bin/protoc-dist"
  unzip -q -o "$archive" -d "$bin/protoc-dist"
  ln -sfn "$bin/protoc-dist/bin/protoc" "$bin/protoc"
fi

if ! "$bin/helm" version --short 2>/dev/null | grep -q "${HELM_VERSION}"; then
  archive="$bin/helm-${HELM_VERSION}.tar.gz"
  download "https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz" "$archive" "$HELM_SHA256"
  tar -C "$bin" -xzf "$archive" --strip-components=1 linux-amd64/helm
fi

download "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl" "$bin/kubectl" "$KUBECTL_SHA256"
chmod +x "$bin/kubectl"

download "https://github.com/kubernetes-sigs/kind/releases/download/${KIND_VERSION}/kind-linux-amd64" "$bin/kind" "$KIND_SHA256"
chmod +x "$bin/kind"

if ! "$bin/shellcheck" --version 2>/dev/null | grep -q "version: ${SHELLCHECK_VERSION#v}"; then
  archive="$bin/shellcheck-${SHELLCHECK_VERSION}.tar.xz"
  download \
    "https://github.com/koalaman/shellcheck/releases/download/${SHELLCHECK_VERSION}/shellcheck-${SHELLCHECK_VERSION}.linux.x86_64.tar.xz" \
    "$archive" \
    "$SHELLCHECK_SHA256"
  tar -C "$bin" -xJf "$archive" --strip-components=1 "shellcheck-${SHELLCHECK_VERSION}/shellcheck"
fi

export PATH="$bin/go/bin:$bin:$PATH"
export GOBIN="$bin"
go install "google.golang.org/protobuf/cmd/protoc-gen-go@${PROTOC_GEN_GO_VERSION}"
go install "google.golang.org/grpc/cmd/protoc-gen-go-grpc@${PROTOC_GEN_GO_GRPC_VERSION}"
