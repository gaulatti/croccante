# croccante front: stream proxy in front of the blue and green colours.
# The official image is built with --with-stream. The active upstream is not
# baked in: deploy/bluegreen.sh mounts a host directory at
# /etc/nginx/croccante, so a cutover is a file write, nginx -t, and a reload.
FROM nginx:1.27-alpine

COPY nginx.conf /etc/nginx/nginx.conf

EXPOSE 1935
