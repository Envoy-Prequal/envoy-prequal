FROM node:22-alpine AS build
WORKDIR /app
COPY package*.json ./
RUN npm install
COPY tsconfig.json ./
COPY app.ts ./
COPY worker_task.ts ./
COPY work ./work
RUN npm run build

FROM envoyproxy/envoy:v1.38.0
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates tini \
 && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
 && apt-get install -y --no-install-recommends nodejs \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev
COPY --from=build /app/dist ./dist
COPY ./entrypoint.sh /usr/local/bin/entrypoint.sh
RUN sed -i 's/\r$//' /usr/local/bin/entrypoint.sh \
 && chmod +x /usr/local/bin/entrypoint.sh

ENV PORT=3001
ENV ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions
ENV ENVOY_CONFIG=/etc/envoy/responder.yaml

ENTRYPOINT ["/usr/bin/tini", "-g", "--", "/usr/local/bin/entrypoint.sh"]
