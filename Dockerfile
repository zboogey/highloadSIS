# ---- build: all binaries ----
FROM golang:1.24 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/server ./cmd/server \
 && CGO_ENABLED=0 go build -o /out/worker ./cmd/worker \
 && CGO_ENABLED=0 go build -o /out/bench ./cmd/bench \
 && CGO_ENABLED=0 go build -o /out/faultdemo ./cmd/faultdemo \
 && CGO_ENABLED=0 go build -o /out/dbbench ./cmd/dbbench

# ---- tools: bench + faultdemo + dbbench (alpine: needs sh for `tee` into results/) ----
FROM alpine:3.20 AS tools
COPY --from=build /out/bench /out/faultdemo /out/dbbench /usr/local/bin/
WORKDIR /results

# ---- server + worker (default target) ----
FROM gcr.io/distroless/static-debian12 AS server
COPY --from=build /out/server /server
COPY --from=build /out/worker /worker
EXPOSE 9090 8080 8081
HEALTHCHECK --interval=3s --timeout=3s --retries=20 CMD ["/server", "-healthcheck"]
ENTRYPOINT ["/server"]
