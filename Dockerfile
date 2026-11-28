# syntax=docker/dockerfile:1.7
# One Dockerfile for both binaries:  docker build --build-arg TARGET=api|worker .

FROM golang:1.27-alpine AS build
WORKDIR /src
COPY . .
ARG TARGET=api
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go mod tidy && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${TARGET}

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata && adduser -D -u 10001 app
COPY --from=build /out/app /usr/local/bin/app
USER app
ENTRYPOINT ["/usr/local/bin/app"]
