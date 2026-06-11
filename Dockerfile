FROM node:20-slim

WORKDIR /app

# Copy package files
COPY package.json ./

# Install dependencies
RUN npm install

# Copy bot code
COPY src/ ./src/

# Run the bot
CMD ["node", "src/index.js"]
