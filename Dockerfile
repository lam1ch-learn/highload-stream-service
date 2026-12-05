FROM golang:1.24-alpine AS build
ENV GOPROXY=https://goproxy.io,direct
WORKDIR /src
COPY go.mod go.sum ./
COPY vendor/ vendor/
COPY . .
RUN go test -mod=vendor ./...
RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags="-s -w" -o /stream-service .
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /stream-service /stream-service
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/stream-service"]
