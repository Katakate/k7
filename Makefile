.PHONY: tools generate lint lint-shell typecheck test test-chart loc check test-e2e test-real-node test-two-node verify-generate

BIN := $(CURDIR)/.tools
export PATH := $(BIN)/go/bin:$(BIN):$(PATH)

tools:
	bash hack/install-tools.sh

generate: tools
	protoc \
	  -I proto \
	  -I $(BIN)/protoc-dist/include \
	  --go_out=. --go_opt=module=github.com/Katakate/k7 \
	  --go-grpc_out=. --go-grpc_opt=module=github.com/Katakate/k7 \
	  proto/driver/v1alpha1/driver.proto
	controller-gen object:headerFile=hack/boilerplate.go.txt paths=./api/...
	controller-gen crd paths=./api/... output:crd:dir=charts/k7/crds
	gofmt -w api internal cmd drivers

verify-generate: generate
	git diff --exit-code -- api internal charts/k7/crds proto

lint: tools
	golangci-lint run ./...

lint-shell: tools
	shellcheck -S warning hack/*.sh check/*.sh test/e2e/*.sh
	@for f in hack/*.sh check/*.sh charts/k7/charts/k7d/scripts/*.sh test/e2e/*.sh; do bash -n "$$f"; done

typecheck:
	go vet ./...

test:
	go test ./...

test-chart: tools
	bash hack/render-chart.sh
	bash hack/test-node-installer.sh

loc:
	bash hack/loc.sh

check: lint lint-shell typecheck test test-chart loc

test-e2e: tools
	bash test/e2e/kind.sh

# Optional K7D=<k7d commit>; default is the commit recorded in hack/real-node-lane.sh.
test-real-node: tools
	bash hack/real-node-lane.sh $(K7D)

# Optional K7D=<k7d commit>; suspend on the first K7_NODE_IPS address, resume on the second.
test-two-node: tools
	bash hack/two-node-suspend.sh $(K7D)
