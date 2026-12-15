FROM --platform=$BUILDPLATFORM golang:1.27.5-bookworm AS build
ARG TARGETOS TARGETARCH
# keep equal to the Makefile
ARG ENVTEST_VERSION=v0.25.3
# keep equal to the Makefile
ARG ENVTEST_K8S_VERSION=1.37.0
WORKDIR /src
COPY go.mod go.sum ./
COPY api ./api
COPY conformance ./conformance
# No go mod download: it would fetch every requirement, including the Go SDK the examples use; go build fetches only what it imports.
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/conformance ./conformance
RUN cp -r "$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@${ENVTEST_VERSION} use ${ENVTEST_K8S_VERSION} --os ${TARGETOS} --arch ${TARGETARCH} --bin-dir /tmp/envtest -p path)" /out/envtest

# The runner drives the docker CLI against the daemon behind the mounted socket.
FROM docker:29.10.1-cli
COPY --from=build /out/envtest /usr/local/kubebuilder/bin
COPY --from=build /out/conformance /conformance
COPY deploy/k8s/crds /crds
ENTRYPOINT ["/conformance"]
