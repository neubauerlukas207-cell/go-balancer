# syntax=docker/dockerfile:1

# --- build: static binaries, no cgo ---
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/balancer ./cmd/balancer \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/dummy ./cmd/dummy

# --- runtime: distroless, no shell, non-root ---
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/balancer /usr/local/bin/balancer
COPY --from=build /out/dummy /usr/local/bin/dummy
COPY examples/balancer.json /etc/go-balancer/balancer.json
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/balancer"]
CMD ["-config", "/etc/go-balancer/balancer.json"]
