# syntax=docker/dockerfile:1
#
# Build from the repository root:
#   docker build -f deploy/Dockerfile -t crucible:0.1.0 .
#   docker build -f deploy/Dockerfile --target calendar -t crucible-booking-calendar:0.1.0 .

FROM golang:1.27 AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-mod=readonly

# Dependencies first so that source edits do not invalidate this layer.
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
COPY examples/booking/calendar ./examples/booking/calendar

ARG VERSION=devel
RUN go build -trimpath \
      -ldflags "-s -w -X github.com/crucible-verify/crucible/internal/buildinfo.Version=${VERSION}" \
      -o /out/crucible ./cmd/crucible
RUN go build -trimpath -ldflags "-s -w" -o /out/calendar ./examples/booking/calendar

# The booking example's calendar service, for running the example's system
# of record in a container. Not part of the default image.
FROM gcr.io/distroless/static-debian12:nonroot AS calendar
COPY --from=build /out/calendar /usr/local/bin/calendar
EXPOSE 18250
ENTRYPOINT ["/usr/local/bin/calendar"]

# The default target: the crucible command line, coordinator and worker.
#
# Distroless: the image holds the static binary and nothing else, no shell
# and no interpreter. A worker running it can drive http targets only.
# Subprocess and plugin targets (including plugins written with the Python
# SDK) start their command inside the worker, so their workers need an image
# that also contains the agent's runtime and code. The binary has no
# dependencies and can be copied into such an image, for example:
#
#   FROM python:3.12-slim-bookworm
#   COPY --from=crucible:0.1.0 /usr/local/bin/crucible /usr/local/bin/crucible
#   COPY --from=ghcr.io/astral-sh/uv:0.13.14 /uv /usr/local/bin/uv
#   WORKDIR /srv/agent
#   COPY . .
#   RUN uv sync --locked --no-dev
#   USER 65532:65532
#   ENTRYPOINT ["/usr/local/bin/crucible"]
#   CMD ["worker"]
#
# The worker's working directory is where relative subprocess and plugin
# commands and dirs resolve. The environment files submitted to such workers
# must use URLs and paths that are valid inside the container.
FROM gcr.io/distroless/static-debian12:nonroot AS crucible
COPY --from=build /out/crucible /usr/local/bin/crucible
EXPOSE 18200
ENTRYPOINT ["/usr/local/bin/crucible"]
CMD ["version"]
