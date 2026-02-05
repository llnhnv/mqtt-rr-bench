FROM --platform=$BUILDPLATFORM golang:1.22-alpine AS build
WORKDIR /app
COPY go.mod ./
RUN go mod download
COPY . ./

ARG TARGETOS=linux
ARG TARGETARCH=arm64
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o loadgen .

FROM alpine:3.19
WORKDIR /
COPY --from=build /app/loadgen /loadgen
RUN chmod +x /loadgen
EXPOSE 8090
ENTRYPOINT ["/loadgen"]
