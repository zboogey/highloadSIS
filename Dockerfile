# ---- build: all three binaries ----
FROM golang:1.24 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/server ./cmd/server \
 && CGO_ENABLED=0 go build -o /out/bench ./cmd/bench \
 && CGO_ENABLED=0 go build -o /out/faultdemo ./cmd/faultdemo

# ---- tools: bench + faultdemo (alpine: needs sh for `tee` into results/) ----
FROM alpine:3.20 AS tools
COPY --from=build /out/bench /out/faultdemo /usr/local/bin/
WORKDIR /results

# ---- server (default target) ----
FROM gcr.io/distroless/static-debian12 AS server
COPY --from=build /out/server /server
EXPOSE 9090 8080
HEALTHCHECK --interval=3s --timeout=3s --retries=20 CMD ["/server", "-healthcheck"]
ENTRYPOINT ["/server"]
