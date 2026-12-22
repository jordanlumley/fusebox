# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY pkg ./pkg
COPY internal ./internal
COPY cmd ./cmd
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/fusebox-proxy ./cmd/fusebox-proxy

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=builder /out/fusebox-proxy /usr/local/bin/fusebox-proxy
COPY fusebox.yaml /etc/fusebox/fusebox.yaml
ENV PORT=4100
ENV POLICY_FILE=/etc/fusebox/fusebox.yaml
EXPOSE 4100
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/fusebox-proxy"]
