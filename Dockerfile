FROM node:22-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY migrations ./migrations
COPY src ./src
USER node
ENV NODE_ENV=production
CMD ["node", "--import", "tsx", "src/main.ts"]
