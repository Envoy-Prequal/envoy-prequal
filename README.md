# Envoy Load-Balancing Mesh Test Setup

This repository contains a small Rust Envoy dynamic module in `src/lib.rs`. The goal of the Docker setup below is to:

- run Envoy in reverse-proxy mode in front of a cluster of synthetic services,
- let those services call back through Envoy to create service-to-service traffic,
- generate load from inside the services themselves so the custom load-balancing policy can be observed,
- scale the number of service instances from one config value instead of hardcoding `service1`, `service2`, and so on,
- export Envoy request latency histograms to Prometheus and visualize them in Grafana,
- mount a compiled dynamic module `.so` into the Envoy container.

## Topology

- `envoy`: reverse proxy and traffic entrypoint
- `service`: one service image that you scale to N replicas using a single config value

Requests flow like this:

```text
service replica -> envoy -> another service replica -> envoy -> ...
```

## Files To Add

Create these files in the `my-lb` directory:

- `docker-compose.yml`
- `envoy/envoy.yaml`
- `service/Dockerfile`
- `service/package.json`
- `service/app.js`
- `monitoring/prometheus.yml`
- `monitoring/grafana/provisioning/datasources/datasource.yml`
- `monitoring/grafana/provisioning/dashboards/dashboards.yml`
- `monitoring/grafana/dashboards/envoy-latency.json`

Add a simple `.env` file or shell variable for the replica count:

- `SERVICE_COUNT=10`

## Service App

`service/app.js`

```javascript
const express = require('express');
const fetch = require('node-fetch');

const app = express();
const NAME = process.env.SERVICE_NAME || 'svc';
const PORT = process.env.PORT || 3000;

app.get('/work', async (req, res) => {
  const depth = parseInt(req.query.depth || '0', 10);
  console.log(`${NAME} got /work depth=${depth}`);

  await new Promise((resolve) => setTimeout(resolve, Math.floor(Math.random() * 50)));

  if (depth > 0) {
    try {
      // Re-enter Envoy so the next hop is load-balanced across the service pool.
      await fetch(`http://envoy:10000/work?depth=${depth - 1}`);
    } catch (error) {
      console.error('forward failed:', error.message);
    }
  }

  res.json({ service: NAME, depth });
});

app.listen(PORT, () => {
  console.log(`${NAME} listening on ${PORT}`);
});
```

`service/package.json`

```json
{
  "name": "mesh-service",
  "version": "1.0.0",
  "main": "app.js",
  "dependencies": {
    "express": "^4.18.2",
    "node-fetch": "^2.6.7"
  }
}
```

`service/Dockerfile`

```dockerfile
FROM node:18-alpine
WORKDIR /app
COPY package.json ./
RUN npm install --production
COPY app.js ./
ENV PORT=3000
CMD ["node", "app.js"]
```

## Envoy Config

`envoy/envoy.yaml`

```yaml
static_resources:
  listeners:
    - name: listener_0
      address:
        socket_address:
          address: 0.0.0.0
          port_value: 10000
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
                stat_prefix: ingress_http
                route_config:
                  name: local_route
                  virtual_hosts:
                    - name: backend
                      domains:
                        - "*"
                      routes:
                        - match:
                            prefix: "/"
                          route:
                            cluster: backend
                http_filters:
                  - name: envoy.filters.http.router

  admin:
    access_log_path: /tmp/envoy_admin_access.log
    address:
      socket_address:
        address: 0.0.0.0
        port_value: 9901

  clusters:
    - name: backend
      connect_timeout: 1s
      type: STRICT_DNS
      dns_lookup_family: V4_ONLY
      load_balancing_policy:
        policies:
          - typed_extension_config:
              name: envoy.load_balancing_policies.dynamic_modules
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.dynamic_modules.v3.DynamicModulesLoadBalancerConfig
                dynamic_module_config:
                  name: my_lb
                lb_policy_name: my_lb
      load_assignment:
        cluster_name: backend
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address:
                      address: service
                      port_value: 3000
```

Envoy exposes latency histograms on its admin stats endpoint at `http://envoy:9901/stats/prometheus`. The Grafana dashboard uses the Envoy histogram metrics for downstream and upstream request time.

## Monitoring Stack

- Prometheus scrapes Envoy every 5 seconds.
- Grafana is pre-provisioned with the Prometheus datasource.
- The dashboard is loaded automatically from `monitoring/grafana/dashboards/envoy-latency.json`.

## Docker Compose

`docker-compose.yml`

```yaml
services:
  envoy:
    image: envoyproxy/envoy:v1.38.0
    command: ["envoy", "-c", "/etc/envoy/envoy.yaml", "--log-level", "info"]
    environment:
      ENVOY_DYNAMIC_MODULES_SEARCH_PATH: /envoy/extensions
    ports:
      - "10000:10000"
      - "9901:9901"
    volumes:
      - ./envoy/envoy.yaml:/etc/envoy/envoy.yaml:ro
      - ./target/release/libmy_lb.so:/envoy/extensions/libmy_lb.so:ro
    depends_on:
      - service

  service:
    build:
      context: ./service
    environment:
      SERVICE_NAME: service
      PORT: 3000
    expose:
      - "3000"

  prometheus:
    image: prom/prometheus:v2.55.0
    command:
      - --config.file=/etc/prometheus/prometheus.yml
      - --storage.tsdb.path=/prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml:ro
    depends_on:
      - envoy

  grafana:
    image: grafana/grafana:11.1.5
    ports:
      - "3000:3000"
    environment:
      GF_SECURITY_ADMIN_USER: admin
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_USERS_ALLOW_SIGN_UP: "false"
    volumes:
      - ./monitoring/grafana/provisioning:/etc/grafana/provisioning:ro
      - ./monitoring/grafana/dashboards:/var/lib/grafana/dashboards:ro
    depends_on:
      - prometheus
```

## Running It

```bash
export $(grep '^SERVICE_COUNT=' .env)
docker compose up --build --scale service="$SERVICE_COUNT"
```

Then drive traffic through Envoy directly. The service replicas generate load themselves by calling back through Envoy when they receive a request:

```bash
curl http://localhost:10000/work?depth=3
```

Open the dashboard at `http://localhost:3000` with `admin` / `admin`, and Prometheus at `http://localhost:9090` if you want to inspect the raw Envoy metrics.

To change the size of the mesh, update the single replica count knob and scale the service accordingly. For now, keep it simple:

- set `SERVICE_COUNT` to the number of replicas you want,
- run `docker compose up --scale service=$SERVICE_COUNT`,
- have each request fan out by using the `depth` parameter so traffic keeps circulating through the replica pool.

## Using Your Dynamic Module

You already have a compiled Rust module in `my-lb/src/lib.rs`. Build it as a shared object and mount it into the Envoy container at the path used in `docker-compose.yml`.

Your current policy is round-robin-style selection in Rust. To test it under load, the important Envoy-side changes are:

- load the `.so` into the Envoy container,
- configure the cluster to use the dynamic module's load-balancing hook,
- keep the synthetic service graph active so you can watch host selection spread across endpoints as services generate requests themselves.

If you want, the next step is to wire the exact Envoy bootstrap for your module version and add the Docker files directly into the repo.
