ARG BALLAST_GO_IMAGE=golang:1.24.2-bookworm
FROM ${BALLAST_GO_IMAGE} AS toolchain
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /usr/local/bin/poolballast ./cmd/poolballast
ENTRYPOINT ["/usr/local/bin/poolballast"]
