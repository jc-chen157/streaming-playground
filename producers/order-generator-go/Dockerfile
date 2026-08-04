ARG GO_VERSION=1.26.5

FROM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
COPY producers/order-generator-go/go.mod producers/order-generator-go/go.sum* ./
RUN go mod download
COPY producers/order-generator-go/ .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/order-generator ./cmd/order-generator

FROM alpine:3.22
RUN apk add --no-cache ca-certificates
COPY --from=build /out/order-generator /usr/local/bin/order-generator
USER 65532:65532
EXPOSE 8088
ENTRYPOINT ["/usr/local/bin/order-generator"]

