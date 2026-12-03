# One image for all three roles (migrate, api, worker).
# docker-compose.yml picks the role by overriding the command.
FROM node:22-alpine

WORKDIR /app
ENV NODE_ENV=production

# Install dependencies first so this layer is cached when only source code changes.
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

COPY migrations ./migrations
COPY src ./src

# Do not run as root.
USER node

# Run node directly (not via npm) so SIGTERM reaches our shutdown handlers.
CMD ["node", "src/api.js"]
