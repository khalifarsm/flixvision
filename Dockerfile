FROM node:18-alpine

RUN apk add --no-cache curl ca-certificates && \
    update-ca-certificates

WORKDIR /app

COPY server.js index.html ./

EXPOSE 3000

HEALTHCHECK --interval=30s --timeout=10s --start-period=15s --retries=3 \
  CMD curl -sf http://localhost:3000/api/status || exit 1

CMD ["node", "server.js"]
