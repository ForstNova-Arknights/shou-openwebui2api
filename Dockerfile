# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.23-alpine AS builder
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/shou-openwebui2api .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata && adduser -D -u 10001 appuser
COPY --from=builder /out/shou-openwebui2api /usr/local/bin/shou-openwebui2api
USER appuser
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/shou-openwebui2api"]
