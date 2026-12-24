FROM nginx:1.27-alpine
# Each proxied request needs one client and one upstream connection.
RUN sed -i -E 's/worker_connections[[:space:]]+[0-9]+;/worker_connections 8192;/' /etc/nginx/nginx.conf \
    && grep -q 'worker_connections 8192;' /etc/nginx/nginx.conf
COPY nginx.conf /etc/nginx/conf.d/default.conf
