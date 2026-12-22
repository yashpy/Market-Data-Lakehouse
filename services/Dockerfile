FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/api ./cmd/ingest && mkdir /landing

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /app/
COPY --from=build --chown=nonroot:nonroot /landing /landing
# Numeric so Kubernetes can verify runAsNonRoot.
USER 65532:65532
ENTRYPOINT ["/app/api"]
