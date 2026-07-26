# Multi-stage build -> distroless runtime. CGO_ENABLED=0 is not optional here:
# it's the single-static-binary constraint from docs/adr/0003-transport-libs.md,
# CI-enforced (see .github/workflows/ci.yml's binary-size + modcheck gates).
FROM golang:1.26-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG VERSION=dev
ARG COMMIT=none
ARG DATE=unknown
ENV CGO_ENABLED=0
RUN go build -ldflags="-s -w -X github.com/deziss/movexa/internal/cli.version=${VERSION} -X github.com/deziss/movexa/internal/cli.commit=${COMMIT} -X github.com/deziss/movexa/internal/cli.date=${DATE}" \
    -o /out/movexa ./cmd/movexa && \
    go build -ldflags="-s -w -X github.com/deziss/movexa/internal/cli.version=${VERSION} -X github.com/deziss/movexa/internal/cli.commit=${COMMIT} -X github.com/deziss/movexa/internal/cli.date=${DATE}" \
    -o /out/movexad ./cmd/movexad

FROM gcr.io/distroless/static-debian12:nonroot AS runtime
COPY --from=build /out/movexa  /usr/local/bin/movexa
COPY --from=build /out/movexad /usr/local/bin/movexad
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/movexad"]
CMD ["serve", "--addr", ":8080"]
