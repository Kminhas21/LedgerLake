# syntax=docker/dockerfile:1
#
# Multi-stage build for LedgerLake's two binaries (cmd/indexer, cmd/api).
#
# This project had no Dockerfile for most of its life, on purpose:
# docker-compose.yml keeps infrastructure in containers and runs both Go
# binaries on the host, straight out of `go run` (see that file's top
# comment and README's "Running it locally"). deploy/k3s/ needs one anyway
# -- without it, deploy/k3s/*.yaml would reference an image
# (ghcr.io/<user>/miniedge-blockchain:latest) that has never been built or
# published, which is exactly the kind of "looks like it works" gap this
# project's README works hard to avoid. This file, plus `docker build`
# actually succeeding or a documented reason it couldn't, is what makes the
# k3s manifests coherent instead of hollow.
#
# One image, two binaries: cmd/indexer and cmd/api are built into the same
# image and selected at deploy time by `command:` in the respective k3s
# manifest (deploy/k3s/ingestor.yaml, deploy/k3s/api.yaml) -- simpler than
# maintaining two Dockerfiles or two build contexts for two binaries that
# share every dependency and this same source tree.
#
# Both binaries use jackc/pgx/v5, a pure-Go Postgres driver -- no cgo
# anywhere in this module -- so the build stage runs CGO_ENABLED=0 and the
# runtime stage can be distroless: no shell, no package manager, nothing
# beyond the compiled binaries and root CA certificates (which cmd/indexer
# needs -- BASE_WS_URL/BASE_HTTP_URL are wss:// and https:// TLS endpoints).
# distroless/static-debian12 ships those certificates; a "FROM scratch"
# runtime would not, and would fail every RPC call with a TLS verification
# error that looks nothing like a missing-certificate problem.

FROM golang:1.26.12-alpine AS builder
WORKDIR /src

# Dependency layer cached separately from source: editing a .go file below
# does not force Docker to redo `go mod download`.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/indexer ./cmd/indexer
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/api ./cmd/api

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/indexer /usr/local/bin/indexer
COPY --from=builder /out/api /usr/local/bin/api
USER nonroot:nonroot

# Deliberately no ENTRYPOINT/CMD naming one binary: this single image
# backs both deploy/k3s/ingestor.yaml and deploy/k3s/api.yaml, and each
# sets its own `command:` (see those files) to pick indexer or api. An
# ENTRYPOINT here would just be dead weight one of the two always
# overrides, and would silently do the wrong thing if a manifest ever
# forgot to override it.
