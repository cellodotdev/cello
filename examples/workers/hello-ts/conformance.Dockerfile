FROM node:26.13.1-alpine3.24 AS deps
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev --no-package-lock --no-audit --no-fund

FROM node:26.13.1-alpine3.24
WORKDIR /app
COPY package.json ./
COPY --from=deps /app/node_modules ./node_modules
COPY src ./src
USER node
CMD ["node", "src/conformance.ts"]
