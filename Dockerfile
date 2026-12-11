# syntax=docker/dockerfile:1
FROM node:22-alpine

WORKDIR /app

# Only the runtime sources are needed; there are no third-party dependencies.
COPY package.json ./
COPY src ./src

# Run as the unprivileged user that ships with the Node image.
RUN mkdir -p /data && chown -R node:node /data /app
USER node

ENV NODE_ENV=production \
    DATA_DIR=/data \
    PORT=8080 \
    HOST=0.0.0.0

VOLUME ["/data"]
EXPOSE 8080

# The health endpoint returns 200 only once recovery has finished and the
# server is accepting requests.
HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||8080)+'/healthz').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

CMD ["node", "src/main.js"]
