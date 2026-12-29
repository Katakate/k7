# Build image digest is hack/versions.env GOLANG_IMAGE.
FROM golang:1.27.3@sha256:e519d3b0a5b285e5aa53ab9eef02bc6bbb9cb04608389b743a136a9ce75f0d1e AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .

ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/controller ./cmd/controller \
 && CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/node-agent ./cmd/node-agent \
 && CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/fake-driver ./cmd/fake-driver \
 && CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/k7d-driver ./cmd/k7d-driver

FROM scratch
COPY --from=build /out/controller /controller
COPY --from=build /out/node-agent /node-agent
COPY --from=build /out/fake-driver /fake-driver
COPY --from=build /out/k7d-driver /k7d-driver
USER 65532:65532
ENTRYPOINT ["/controller"]
