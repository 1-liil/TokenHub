FROM nginx:1.25-alpine

RUN rm -f /etc/nginx/conf.d/default.conf

COPY nginx.k8s.conf /etc/nginx/conf.d/default.conf
COPY . /usr/share/nginx/html/

# Remove build/config files from static web root
RUN rm -rf /usr/share/nginx/html/Dockerfile \
           /usr/share/nginx/html/.dockerignore \
           /usr/share/nginx/html/nginx.k8s.conf \
           /usr/share/nginx/html/.git \
           /usr/share/nginx/html/.gitignore

EXPOSE 80
