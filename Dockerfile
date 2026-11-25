ARG GO_IMAGE=golang:1.24.2-bookworm
FROM ${GO_IMAGE} AS build
ARG GOPROXY=https://proxy.golang.org
ARG GO_TOOLCHAIN_PATH=/opt/forgecache-go-1.24.2/bin
ENV PATH=${GO_TOOLCHAIN_PATH}:${PATH} GOPROXY=${GOPROXY} GOTOOLCHAIN=local CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN go build -mod=readonly -trimpath -o /out/keyraft ./cmd/keyraft && \
    go build -mod=readonly -trimpath -o /out/keyraftctl ./cmd/keyraftctl

FROM build AS check
RUN go version && go vet -mod=readonly ./... && go test -mod=readonly -count=1 ./...

FROM scratch AS runtime
COPY --from=build /out/keyraft /bin/keyraft
COPY --from=build /out/keyraftctl /bin/keyraftctl
USER 65532:65532
ENTRYPOINT ["/bin/keyraft"]
