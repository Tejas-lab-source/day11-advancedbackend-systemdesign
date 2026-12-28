# Stage 1: build the dashboard into plain HTML, CSS and JavaScript files.
FROM node:26.15.1-slim AS dashboard
WORKDIR /app
COPY package.json package-lock.json .npmrc ./
COPY backend/package.json backend/
COPY frontend/package.json frontend/
RUN npm ci
COPY backend/src/types.ts backend/src/
COPY frontend frontend
RUN npm run build

# Stage 2: the backend. Node runs TypeScript files directly, so there is no build step.
FROM node:26.15.1-slim
WORKDIR /app
ENV NODE_ENV=production
COPY package.json package-lock.json .npmrc ./
COPY backend/package.json backend/
COPY frontend/package.json frontend/
RUN npm ci --omit=dev --workspace backend
COPY backend backend
COPY --from=dashboard /app/frontend/dist frontend/dist
USER node
EXPOSE 3000
CMD ["node", "backend/src/server.ts"]
