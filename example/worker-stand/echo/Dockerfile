# echo image. Build context - this directory.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/echo .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/echo /usr/local/bin/echo
ENTRYPOINT ["/usr/local/bin/echo"]
