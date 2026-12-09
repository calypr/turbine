# syntax=docker/dockerfile:1
FROM golang:1.26 AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY cmd/ ./cmd/
COPY pkg/ ./pkg/
RUN CGO_ENABLED=0 go build -trimpath -o /out/turbine .

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/turbine /usr/local/bin/turbine
COPY LICENSE /usr/share/doc/turbine/LICENSE
EXPOSE 9080
ENTRYPOINT ["/usr/local/bin/turbine"]
CMD ["serve"]
