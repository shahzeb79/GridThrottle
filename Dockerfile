FROM golang:1.27.3 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/carbon-backpressure-controller .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/carbon-backpressure-controller /carbon-backpressure-controller
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/carbon-backpressure-controller"]
