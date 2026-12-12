FROM node:22-alpine

WORKDIR /app

COPY package.json package-lock.json* ./
RUN npm install --omit=dev

COPY src ./src

# Overridden by docker-compose to run src/simulator.js in the simulator service.
CMD ["node", "src/engine.js"]
