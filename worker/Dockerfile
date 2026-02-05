FROM --platform=$BUILDPLATFORM golang:1.22-alpine AS build
WORKDIR /app
COPY go.mod ./
RUN go mod download
COPY . ./

ARG TARGETOS=linux
ARG TARGETARCH=arm64
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o worker .

FROM alpine:3.19
WORKDIR /
COPY --from=build /app/worker /worker
RUN chmod +x /worker
EXPOSE 8080 6060
ENTRYPOINT ["/worker"]
