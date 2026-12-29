# The pre-install check with the chart it checks. Build from the repository root:
#   docker build -f check/Dockerfile -t ghcr.io/katakate/k7-check:0.1.0 .
# The versions and checksums are the ones in hack/versions.env.
FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
RUN apk add --no-cache bash curl jq
RUN curl -fsSL -o /usr/local/bin/kubectl https://dl.k8s.io/release/v1.37.1/bin/linux/amd64/kubectl \
 && echo "65691ff77eb6fa44c908b77a1082c9f092c3b9733b5cefabec0d1104890e21a8  /usr/local/bin/kubectl" | sha256sum -c - \
 && chmod 0755 /usr/local/bin/kubectl \
 && curl -fsSL -o /tmp/helm.tgz https://get.helm.sh/helm-v3.22.1-linux-amd64.tar.gz \
 && echo "896cf63684a42a723d61c980369d6e588330927deb13676ca0d85006dd6da0ea  /tmp/helm.tgz" | sha256sum -c - \
 && tar -C /usr/local/bin -xzf /tmp/helm.tgz --strip-components=1 linux-amd64/helm \
 && rm /tmp/helm.tgz
COPY charts/k7 /k7
COPY check/k7-check.sh /usr/local/bin/k7-check
ENV K7_CHART=/k7 K7_CHART_NAME=oci://ghcr.io/katakate/charts/k7 KUBECONFIG=/kubeconfig
ENTRYPOINT ["k7-check"]
